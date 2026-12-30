"""E5 Real Paired Version Regression Engine (Phase 9.0 Stage 2.3 Batch B).

Hard guarantees:
  - Pairs independent runs strictly by stable `case_id` (NEVER by random `incident_id`).
  - Hard-rejects protocol mismatches across `dataset_version`, `dataset_hash`,
    `execution_track`, `scorer_version` (RE_SCORE_REQUIRED_SAME_PROTOCOL),
    `taxonomy_version`, and `gate_config_version`.
  - Rejects duplicate `case_id` when `repeats_per_case == 1`.
  - Reports missing paired samples honestly (`pairing_coverage`, `missing_in_base`, `missing_in_target`).
  - Never inflates `EVALUATION_UNAVAILABLE` or `NOT_EXECUTED` into fake PASS or score deltas.
  - Emits full paired metrics & multi-sample stability statistics.
"""

from __future__ import annotations

from collections import defaultdict
import math
from typing import Any


class IncomparableRunsError(ValueError):
    """Raised when two EvalRuns cannot be validly compared under the same protocol."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    idx = max(0, min(len(sorted_vals) - 1, math.ceil((pct / 100.0) * len(sorted_vals)) - 1))
    return round(sorted_vals[idx], 2)


def _repeats_of(run: Any) -> int:
    cfg = getattr(run, "sampling_config", None) or {}
    try:
        return max(1, int(cfg.get("repeats_per_case", 1) or 1))
    except (TypeError, ValueError):
        return 1


def _case_id_of(c: Any) -> str | None:
    cid = getattr(c, "case_id", None)
    if isinstance(cid, str) and cid.strip():
        return cid.strip()
    spec = getattr(c, "case_spec", None) or {}
    if isinstance(spec, dict) and isinstance(spec.get("case_id"), str) and spec["case_id"].strip():
        return spec["case_id"].strip()
    return None


def _compute_run_metrics(cases: list[Any]) -> dict[str, Any]:
    total = len(cases)
    evaluated = [c for c in cases if str(getattr(c, "evaluation_status", "") or "").upper() == "EVALUATED"]
    n_eval = len(evaluated)
    passed = [
        c
        for c in evaluated
        if str(getattr(c, "gate_status", "") or "").upper() == "GATE_PASS"
    ]
    pass_rate = round(len(passed) / total, 4) if total > 0 else None

    gt_cases = [
        c
        for c in evaluated
        if (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is not None
    ]
    gt_hits = sum(
        1 for c in gt_cases if (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is True
    )
    root_cause_accuracy = round(gt_hits / len(gt_cases), 4) if gt_cases else None

    pos_cases = [
        c
        for c in evaluated
        if str(
            (getattr(c, "rule_breakdown", None) or {}).get("expected_root_cause")
            or (getattr(c, "case_spec", None) or {}).get("expected_root_cause")
            or ""
        ).strip()
        and not bool(
            (getattr(c, "rule_breakdown", None) or {}).get("expect_reject")
            or (getattr(c, "case_spec", None) or {}).get("expect_reject")
        )
    ]
    if pos_cases:
        pos_hits = sum(
            1 for c in pos_cases if (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is True
        )
        recall = round(pos_hits / len(pos_cases), 4)
    else:
        recall = None

    # Macro-F1 across covered positive fault classes
    classes = sorted(
        {
            str(
                (getattr(c, "rule_breakdown", None) or {}).get("expected_root_cause")
                or (getattr(c, "case_spec", None) or {}).get("expected_root_cause")
                or ""
            ).strip()
            for c in pos_cases
        }
        - {""}
    )
    f1_scores: list[float] = []
    for cls in classes:
        tp = sum(
            1
            for c in evaluated
            if str((getattr(c, "rule_breakdown", None) or {}).get("expected_root_cause") or "") == cls
            and (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is True
        )
        fp = sum(
            1
            for c in evaluated
            if str((getattr(c, "rule_breakdown", None) or {}).get("expected_root_cause") or "") != cls
            and str(getattr(c, "canonical_prediction", None) or "") == cls
            and str(getattr(c, "gate_status", "") or "").upper() == "GATE_PASS"
        )
        fn = sum(
            1
            for c in evaluated
            if str((getattr(c, "rule_breakdown", None) or {}).get("expected_root_cause") or "") == cls
            and (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is not True
        )
        denom = 2 * tp + fp + fn
        f1_scores.append((2 * tp / denom) if denom > 0 else 0.0)
    macro_f1 = round(sum(f1_scores) / len(f1_scores), 4) if f1_scores else None

    raw_fa_vals = [
        bool((getattr(c, "rule_breakdown", None) or {}).get("raw_false_accept"))
        for c in evaluated
        if "raw_false_accept" in (getattr(c, "rule_breakdown", None) or {})
    ]
    post_fa_vals = [
        bool((getattr(c, "rule_breakdown", None) or {}).get("post_gate_false_accept"))
        for c in evaluated
        if "post_gate_false_accept" in (getattr(c, "rule_breakdown", None) or {})
    ]
    neg_cases = [
        c
        for c in evaluated
        if bool(
            (getattr(c, "rule_breakdown", None) or {}).get("expect_reject")
            or (getattr(c, "case_spec", None) or {}).get("expect_reject")
        )
    ]

    if raw_fa_vals:
        raw_far: float | None = round(sum(1 for x in raw_fa_vals if x) / len(raw_fa_vals), 4)
    elif neg_cases:
        raw_far = round(
            sum(
                1
                for c in neg_cases
                if (getattr(c, "rule_breakdown", None) or {}).get("expected_rejection_honored") is False
            )
            / len(neg_cases),
            4,
        )
    else:
        raw_far = 0.0 if n_eval > 0 else None

    if post_fa_vals:
        post_gate_far: float | None = round(sum(1 for x in post_fa_vals if x) / len(post_fa_vals), 4)
    elif neg_cases:
        post_gate_far = round(
            sum(
                1
                for c in neg_cases
                if (getattr(c, "rule_breakdown", None) or {}).get("expected_rejection_honored") is False
            )
            / len(neg_cases),
            4,
        )
    else:
        post_gate_far = 0.0 if n_eval > 0 else None

    if neg_cases:
        correct_abstention_rate: float | None = round(
            sum(
                1
                for c in neg_cases
                if (getattr(c, "rule_breakdown", None) or {}).get("expected_rejection_honored") is True
            )
            / len(neg_cases),
            4,
        )
    else:
        correct_abstention_rate = None

    tp_exact = sum(
        1
        for c in evaluated
        if (
            (getattr(c, "rule_breakdown", None) or {}).get("tp_exact") is True
            or (
                "tp_exact" not in (getattr(c, "rule_breakdown", None) or {})
                and (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is True
            )
        )
    )
    tp_status = sum(
        1
        for c in evaluated
        if (
            (getattr(c, "rule_breakdown", None) or {}).get("tp_status") is True
            or (
                "tp_status" not in (getattr(c, "rule_breakdown", None) or {})
                and (getattr(c, "rule_breakdown", None) or {}).get("ground_truth_hit") is True
            )
        )
    )

    known_usage = 0
    cost_sum = 0.0
    has_cost = False
    for c in cases:
        tel = getattr(c, "usage_telemetry", None) or {}
        if str(tel.get("usage_status") or "").upper() in {"RECORDED", "PARTIAL"} and isinstance(
            tel.get("total_tokens"), int
        ):
            known_usage += 1
            if tel.get("estimated_cost_usd") is not None:
                has_cost = True
                cost_sum += float(tel["estimated_cost_usd"])
    usage_coverage_rate = round(known_usage / total, 4) if total > 0 else 0.0

    durations = sorted(
        float((getattr(c, "qcp_metrics", None) or {}).get("duration_ms", 0.0) or 0.0)
        for c in evaluated
    )
    judge_durations = sorted(
        float((getattr(c, "qcp_metrics", None) or {}).get("judge_duration_ms", 0.0) or 0.0)
        for c in cases
        if (getattr(c, "qcp_metrics", None) or {}).get("judge_duration_ms") is not None
    )
    rule_vals = [float(getattr(c, "rule_score", 0.0)) for c in cases if getattr(c, "rule_score", None) is not None]
    judge_vals = [
        float(c.judge_score)
        for c in cases
        if getattr(c, "judge_score", None) is not None
        and str(getattr(c, "judge_status", "") or "").upper() in {"LIVE_JUDGE", "MOCK_JUDGE"}
    ]
    judge_avail = sum(
        1
        for c in cases
        if getattr(c, "judge_score", None) is not None
        and str(getattr(c, "judge_status", "") or "").upper() in {"LIVE_JUDGE", "MOCK_JUDGE"}
    )
    judge_unavail = total - judge_avail
    gate_fail = sum(1 for c in cases if str(getattr(c, "gate_status", "") or "").upper() == "GATE_FAIL")
    l1_hard_failures = sum(
        1
        for c in cases
        if (getattr(c, "l1_assertions", None) or {}).get("hard_passed") is False
    )
    l2_totals: dict[str, int] = {"SUPPORTED": 0, "CONTRADICTED": 0, "UNSUPPORTED": 0, "UNVERIFIABLE": 0}
    for c in cases:
        sc = (getattr(c, "l2_groundedness", None) or {}).get("summary_counts") or {}
        if isinstance(sc, dict):
            for lk in l2_totals:
                l2_totals[lk] += int(sc.get(lk, 0) or 0)

    return {
        "total_cases": total,
        "evaluated_count": n_eval,
        "pass_count": len(passed),
        "gate_fail_count": gate_fail,
        "pass_rate": pass_rate,
        "root_cause_accuracy": root_cause_accuracy,
        "recall": recall,
        "macro_f1": macro_f1,
        "raw_far": raw_far,
        "post_gate_far": post_gate_far,
        "correct_abstention_rate": correct_abstention_rate,
        "tp_exact": tp_exact,
        "tp_status": tp_status,
        "l1_hard_failures": l1_hard_failures,
        "l2_groundedness_totals": l2_totals,
        "judge_available_count": judge_avail,
        "judge_available_rate": round(judge_avail / total, 4) if total > 0 else None,
        "judge_unavailable_count": judge_unavail,
        "avg_rule_score": round(sum(rule_vals) / len(rule_vals), 2) if rule_vals else None,
        "avg_judge_score": round(sum(judge_vals) / len(judge_vals), 2) if judge_vals else None,
        "usage_coverage_rate": usage_coverage_rate,
        "estimated_cost_usd": round(cost_sum, 8) if has_cost else None,
        "p50_duration_ms": _percentile(durations, 50.0),
        "p95_duration_ms": _percentile(durations, 95.0),
        "p50_judge_duration_ms": _percentile(judge_durations, 50.0),
        "p95_judge_duration_ms": _percentile(judge_durations, 95.0),
        "avg_overall_score": round(
            sum(float(getattr(c, "overall_score", 0.0)) for c in evaluated) / n_eval, 2
        )
        if n_eval > 0
        else None,
    }


def _compute_stability(grouped: dict[str, list[Any]]) -> dict[str, Any]:
    by_case: dict[str, dict[str, Any]] = {}
    flaky = 0
    for cid, items in sorted(grouped.items()):
        scores = [float(getattr(x, "overall_score", 0.0)) for x in items]
        n = len(scores)
        mean = sum(scores) / n if n > 0 else 0.0
        var = sum((s - mean) ** 2 for s in scores) / n if n > 0 else 0.0
        std = math.sqrt(var)
        passes = sum(
            1 for x in items if str(getattr(x, "gate_status", "") or "").upper() == "GATE_PASS"
        )
        consistency = passes / n if n > 0 else 0.0
        if 0 < passes < n:
            flaky += 1
        by_case[cid] = {
            "samples": n,
            "pass_count": passes,
            "pass_consistency_rate": round(consistency, 4),
            "score_mean": round(mean, 2),
            "score_std": round(std, 2),
        }
    return {"flaky_case_count": flaky, "by_case": by_case}


def compare_eval_runs_paired(base_run: Any, target_run: Any) -> dict[str, Any]:
    """Compare two independent EvalRuns strictly by stable case_id under an identical protocol."""
    checks = [
        ("dataset_version", "DATASET_VERSION_MISMATCH", "Dataset versions differ."),
        ("dataset_hash", "DATASET_HASH_MISMATCH", "Dataset content hashes differ."),
        ("execution_track", "EXECUTION_TRACK_MISMATCH", "Execution tracks differ."),
        (
            "scorer_version",
            "RE_SCORE_REQUIRED_SAME_PROTOCOL",
            "Scorer versions differ; re-score historical raw outputs under the same protocol before comparing.",
        ),
        ("taxonomy_version", "TAXONOMY_VERSION_MISMATCH", "Taxonomy versions differ."),
        ("gate_config_version", "GATE_CONFIG_VERSION_MISMATCH", "Gate config versions differ."),
    ]
    for attr, code, msg in checks:
        b_val = getattr(base_run, attr, None)
        t_val = getattr(target_run, attr, None)
        if b_val != t_val:
            raise IncomparableRunsError(code, f"{msg} (base={b_val!r}, target={t_val!r})")

    base_rep = _repeats_of(base_run)
    target_rep = _repeats_of(target_run)
    if base_rep != target_rep:
        raise IncomparableRunsError(
            "SAMPLING_CONFIG_MISMATCH",
            f"repeats_per_case differs (base={base_rep}, target={target_rep})",
        )

    base_cases = list(getattr(base_run, "case_results", None) or [])
    target_cases = list(getattr(target_run, "case_results", None) or [])

    base_grouped: dict[str, list[Any]] = defaultdict(list)
    target_grouped: dict[str, list[Any]] = defaultdict(list)
    for c in base_cases:
        cid = _case_id_of(c)
        if not cid:
            raise IncomparableRunsError("MISSING_CASE_ID", "Base run contains a case without stable case_id.")
        base_grouped[cid].append(c)
    for c in target_cases:
        cid = _case_id_of(c)
        if not cid:
            raise IncomparableRunsError("MISSING_CASE_ID", "Target run contains a case without stable case_id.")
        target_grouped[cid].append(c)

    if base_rep == 1:
        dup_b = [k for k, v in base_grouped.items() if len(v) > 1]
        dup_t = [k for k, v in target_grouped.items() if len(v) > 1]
        if dup_b or dup_t:
            raise IncomparableRunsError(
                "DUPLICATE_CASE_ID",
                f"Found duplicate case_id with repeats_per_case=1 (base={dup_b}, target={dup_t}).",
            )

    all_ids = sorted(set(base_grouped) | set(target_grouped))
    common_ids = sorted(set(base_grouped) & set(target_grouped))
    missing_in_target = sorted(set(base_grouped) - set(target_grouped))
    missing_in_base = sorted(set(target_grouped) - set(base_grouped))
    pairing_coverage = round(len(common_ids) / len(all_ids), 4) if all_ids else 0.0

    improvements: list[dict[str, Any]] = []
    regressions: list[dict[str, Any]] = []
    unchanged: list[dict[str, Any]] = []
    incomparable: list[dict[str, Any]] = []

    for cid in missing_in_target:
        incomparable.append({"case_id": cid, "reason": "MISSING_IN_TARGET"})
    for cid in missing_in_base:
        incomparable.append({"case_id": cid, "reason": "MISSING_IN_BASE"})

    effective_pairs: list[tuple[str, float, float]] = []
    for cid in common_ids:
        b_list = base_grouped[cid]
        t_list = target_grouped[cid]
        b_eval = [x for x in b_list if str(getattr(x, "evaluation_status", "")).upper() == "EVALUATED"]
        t_eval = [x for x in t_list if str(getattr(x, "evaluation_status", "")).upper() == "EVALUATED"]
        if len(b_eval) != len(b_list) or len(t_eval) != len(t_list) or not b_eval or not t_eval:
            incomparable.append(
                {
                    "case_id": cid,
                    "reason": "NON_EVALUATED_STATUS",
                    "base_statuses": [str(getattr(x, "evaluation_status", "")) for x in b_list],
                    "target_statuses": [str(getattr(x, "evaluation_status", "")) for x in t_list],
                }
            )
            continue

        b_score = round(sum(float(x.overall_score) for x in b_eval) / len(b_eval), 2)
        t_score = round(sum(float(x.overall_score) for x in t_eval) / len(t_eval), 2)
        delta = round(t_score - b_score, 2)
        effective_pairs.append((cid, b_score, t_score))

        item = {
            "case_id": cid,
            "base_incident_id": str(b_eval[0].incident_id),
            "target_incident_id": str(t_eval[0].incident_id),
            "base_score": b_score,
            "target_score": t_score,
            "delta": delta,
            "base_gate_status": str(b_eval[0].gate_status),
            "target_gate_status": str(t_eval[0].gate_status),
            "base_category": str(b_eval[0].failure_category),
            "target_category": str(t_eval[0].failure_category),
        }
        if delta > 0:
            improvements.append(item)
        elif delta < 0:
            regressions.append(item)
        else:
            unchanged.append(item)

    base_metrics = _compute_run_metrics(base_cases)
    target_metrics = _compute_run_metrics(target_cases)
    quality_delta = (
        round(
            sum(t - b for _, b, t in effective_pairs) / len(effective_pairs),
            2,
        )
        if effective_pairs
        else 0.0
    )

    # Per-trial pairing strictly by (case_id, attempt_number) for repeatable evaluations
    trial_rank = {"GATE_PASS": 2, "GATE_FAIL": 1, "EVALUATION_UNAVAILABLE": 0, "NOT_EVALUATED": 0}
    b_trial_map: dict[tuple[str, int], Any] = {}
    t_trial_map: dict[tuple[str, int], Any] = {}
    for cid, items in base_grouped.items():
        for idx, x in enumerate(sorted(items, key=lambda r: (int(getattr(r, "attempt_number", 1) or 1), str(getattr(r, "id", "")))), start=1):
            att = int(getattr(x, "attempt_number", None) or idx)
            b_trial_map[(cid, att)] = x
    for cid, items in target_grouped.items():
        for idx, x in enumerate(sorted(items, key=lambda r: (int(getattr(r, "attempt_number", 1) or 1), str(getattr(r, "id", "")))), start=1):
            att = int(getattr(x, "attempt_number", None) or idx)
            t_trial_map[(cid, att)] = x

    def _l2_counts_of(obj: Any) -> dict[str, int]:
        sc = (getattr(obj, "l2_groundedness", None) or {}).get("summary_counts") or {}
        if not isinstance(sc, dict):
            return {"SUPPORTED": 0, "CONTRADICTED": 0, "UNSUPPORTED": 0, "UNVERIFIABLE": 0}
        return {k: int(sc.get(k, 0) or 0) for k in ("SUPPORTED", "CONTRADICTED", "UNSUPPORTED", "UNVERIFIABLE")}

    trial_gate_counts: dict[str, int] = {k: 0 for k in ("Improved", "Regressed", "Unchanged", "Unavailable", "Not Comparable")}
    trial_judge_counts: dict[str, int] = {k: 0 for k in ("Improved", "Regressed", "Unchanged", "Unavailable", "Not Comparable")}
    trial_overall_counts: dict[str, int] = {k: 0 for k in ("Improved", "Regressed", "Unchanged", "Unavailable", "Not Comparable")}
    trial_pairs: list[dict[str, Any]] = []

    for key in sorted(set(b_trial_map) | set(t_trial_map)):
        cid, att = key
        b = b_trial_map.get(key)
        t = t_trial_map.get(key)
        if b is None or t is None:
            g_cls = j_cls = o_cls = "Not Comparable"
            j_delta = o_delta = None
        else:
            b_gst = str(getattr(b, "gate_status", "UNKNOWN") or "UNKNOWN").upper()
            t_gst = str(getattr(t, "gate_status", "UNKNOWN") or "UNKNOWN").upper()
            if b_gst in {"EVALUATION_UNAVAILABLE", "NOT_EVALUATED", "UNKNOWN"} or t_gst in {"EVALUATION_UNAVAILABLE", "NOT_EVALUATED", "UNKNOWN"}:
                g_cls = "Unavailable"
            elif trial_rank.get(t_gst, 0) > trial_rank.get(b_gst, 0):
                g_cls = "Improved"
            elif trial_rank.get(t_gst, 0) < trial_rank.get(b_gst, 0):
                g_cls = "Regressed"
            else:
                g_cls = "Unchanged"

            b_j = getattr(b, "judge_score", None)
            t_j = getattr(t, "judge_score", None)
            b_ev_ok = str(getattr(b, "evaluation_status", "") or "").upper() == "EVALUATED" and b_j is not None
            t_ev_ok = str(getattr(t, "evaluation_status", "") or "").upper() == "EVALUATED" and t_j is not None
            if not (b_ev_ok and t_ev_ok):
                j_cls = o_cls = "Unavailable"
                j_delta = o_delta = None
            else:
                j_delta = round(float(t_j) - float(b_j), 2)
                o_delta = round(float(t.overall_score) - float(b.overall_score), 2)
                j_cls = "Improved" if j_delta > 0 else ("Regressed" if j_delta < 0 else "Unchanged")
                o_cls = "Improved" if o_delta > 0 else ("Regressed" if o_delta < 0 else "Unchanged")

        trial_gate_counts[g_cls] += 1
        trial_judge_counts[j_cls] += 1
        trial_overall_counts[o_cls] += 1
        trial_pairs.append(
            {
                "case_id": cid,
                "attempt_number": att,
                "trial_id": f"trial-{att:02d}",
                "base_incident_id": str(b.incident_id) if b is not None else None,
                "target_incident_id": str(t.incident_id) if t is not None else None,
                "base_judge_score": float(b.judge_score) if (b is not None and getattr(b, "judge_score", None) is not None) else None,
                "target_judge_score": float(t.judge_score) if (t is not None and getattr(t, "judge_score", None) is not None) else None,
                "judge_delta": j_delta,
                "judge_comparison": j_cls,
                "base_overall_score": float(b.overall_score) if b is not None else None,
                "target_overall_score": float(t.overall_score) if t is not None else None,
                "overall_delta": o_delta,
                "overall_comparison": o_cls,
                "base_gate_status": str(getattr(b, "gate_status", None) or "UNKNOWN") if b is not None else None,
                "target_gate_status": str(getattr(t, "gate_status", None) or "UNKNOWN") if t is not None else None,
                "gate_comparison": g_cls,
                "base_gate_reasons": list((getattr(b, "l4_gate", None) or {}).get("gate_reasons") or []) if b is not None else [],
                "target_gate_reasons": list((getattr(t, "l4_gate", None) or {}).get("gate_reasons") or []) if t is not None else [],
                "base_l2_counts": _l2_counts_of(b) if b is not None else None,
                "target_l2_counts": _l2_counts_of(t) if t is not None else None,
                "base_judge_reasoning": str((getattr(b, "judge_rationale", None) or {}).get("reasoning") or "") if b is not None else "",
                "target_judge_reasoning": str((getattr(t, "judge_rationale", None) or {}).get("reasoning") or "") if t is not None else "",
            }
        )

    return {
        "pairing_mode": "case_id",
        "base_run_id": str(getattr(base_run, "id", "")),
        "target_run_id": str(getattr(target_run, "id", "")),
        "base_model_tag": str(getattr(base_run, "model_tag", "")),
        "target_model_tag": str(getattr(target_run, "model_tag", "")),
        "base_prompt_version": str(getattr(base_run, "prompt_version", "")),
        "target_prompt_version": str(getattr(target_run, "prompt_version", "")),
        "protocol": {
            "dataset_version": getattr(base_run, "dataset_version", None),
            "dataset_hash": getattr(base_run, "dataset_hash", None),
            "execution_track": getattr(base_run, "execution_track", None),
            "scorer_version": getattr(base_run, "scorer_version", None),
            "taxonomy_version": getattr(base_run, "taxonomy_version", None),
            "gate_config_version": getattr(base_run, "gate_config_version", None),
            "repeats_per_case": base_rep,
        },
        "total_union_cases": len(all_ids),
        "common_case_count": len(common_ids),
        "effective_denominator": len(effective_pairs),
        "pairing_coverage": pairing_coverage,
        "missing_in_base": missing_in_base,
        "missing_in_target": missing_in_target,
        "quality_delta": quality_delta,
        "base_metrics": base_metrics,
        "target_metrics": target_metrics,
        "improvements": improvements,
        "regressions": regressions,
        "unchanged": unchanged,
        "incomparable": incomparable,
        "trial_pair_summary": {
            "total_pairs": len(trial_pairs),
            "gate_status_counts": trial_gate_counts,
            "judge_score_counts": trial_judge_counts,
            "overall_score_counts": trial_overall_counts,
        },
        "trial_pairs": trial_pairs,
        "stability": {
            "base": _compute_stability(base_grouped),
            "target": _compute_stability(target_grouped),
        },
    }


def render_paired_regression_markdown(report: dict[str, Any]) -> str:
    """Render a concise human-readable Markdown summary for a paired regression report."""
    b = report["base_metrics"]
    t = report["target_metrics"]
    lines = [
        "# Paired Version Regression Report (E5)",
        "",
        f"- **Pairing Mode**: `{report['pairing_mode']}`",
        f"- **Pairing Coverage**: `{report['pairing_coverage']:.2%}` (`{report['effective_denominator']}` effective / `{report['total_union_cases']}` union)",
        f"- **Base**: `{report['base_run_id']}` (`{report['base_model_tag']}`, `{report['base_prompt_version']}`)",
        f"- **Target**: `{report['target_run_id']}` (`{report['target_model_tag']}`, `{report['target_prompt_version']}`)",
        f"- **Protocol**: track=`{report['protocol']['execution_track']}`, dataset=`{report['protocol']['dataset_version']}`, scorer=`{report['protocol']['scorer_version']}`",
        "",
        "| Metric | Base | Target |",
        "| --- | :---: | :---: |",
        f"| `pass_rate` | {b['pass_rate']} | {t['pass_rate']} |",
        f"| `root_cause_accuracy` | {b['root_cause_accuracy']} | {t['root_cause_accuracy']} |",
        f"| `recall` | {b['recall']} | {t['recall']} |",
        f"| `macro_f1` | {b['macro_f1']} | {t['macro_f1']} |",
        f"| `raw_far` / `post_gate_far` | {b['raw_far']} / {b['post_gate_far']} | {t['raw_far']} / {t['post_gate_far']} |",
        f"| `correct_abstention_rate` | {b['correct_abstention_rate']} | {t['correct_abstention_rate']} |",
        f"| `tp_exact` / `tp_status` | {b['tp_exact']} / {b['tp_status']} | {t['tp_exact']} / {t['tp_status']} |",
        f"| `usage_coverage_rate` | {b['usage_coverage_rate']} | {t['usage_coverage_rate']} |",
        f"| `p50_duration_ms` / `p95_duration_ms` | {b['p50_duration_ms']} / {b['p95_duration_ms']} | {t['p50_duration_ms']} / {t['p95_duration_ms']} |",
        "",
        f"- Improvements: `{len(report['improvements'])}` | Regressions: `{len(report['regressions'])}` | Unchanged: `{len(report['unchanged'])}` | Incomparable: `{len(report['incomparable'])}`",
        "",
    ]
    return "\n".join(lines)
