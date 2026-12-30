"""E4 Fail-Loud Judge Evaluator using public LLMProvider contract (Phase 9.0 Stage 2.2 Batch B).

Hard guarantees:
  1. Never accesses private `_complete_json` on any provider.
  2. Sends ONLY filtered `effective_evidence` (stripped MOCK never leaks into LIVE Judge).
  3. Wraps logs/tool outputs/diagnostic summary inside `<UNTRUSTED_TELEMETRY_DATA>` delimiters.
  4. Validates score bounds [0, 100] and `cited_evidence_keys` against real keys in effective_evidence.
  5. On LIVE track errors (503, timeout, malformed JSON, invalid citation, or Mock provider misuse),
     returns `(None, {"judge_status": "EVALUATION_UNAVAILABLE", ...})` with ZERO silent Mock fallback.
  6. Mock Judge is allowed ONLY on explicit simulation tracks (`T1_DETERMINISTIC`, `T2_SIMULATED_FAULT`, `mock`, `UNKNOWN`).
"""

from __future__ import annotations

import logging
from typing import Any

from pydantic import ValidationError

from app.agents.llm import (
    JudgeRubricRequest,
    JudgeRubricResponse,
    LLMProvider,
    MockLLMProvider,
)

logger = logging.getLogger(__name__)

SIMULATION_TRACKS: frozenset[str] = frozenset(
    {"T1_DETERMINISTIC", "T2_SIMULATED_FAULT", "MOCK", "UNKNOWN"}
)
LIVE_TRACKS: frozenset[str] = frozenset(
    {"T3_LIVE_INFRA_READONLY", "T4_LIVE_LLM_BUDGETED", "LIVE"}
)


def _clamp_score(value: float) -> float:
    return round(max(0.0, min(100.0, float(value))), 2)


def _allowed_evidence_keys(eff_ev: dict[str, Any]) -> set[str]:
    keys: set[str] = set()
    for src_key, block in eff_ev.items():
        if isinstance(block, dict):
            keys.add(f"effective_evidence.{src_key}")
            for inner in block.keys():
                keys.add(f"effective_evidence.{src_key}.{inner}")
    return keys


def _unavailable_result(reason: str, *, error_class: str) -> tuple[None, dict[str, Any]]:
    return None, {
        "provider_mode": "unavailable",
        "judge_status": "EVALUATION_UNAVAILABLE",
        "error_class": error_class,
        "rubric_scores": None,
        "cited_evidence_keys": [],
        "reasoning": f"EVALUATION_UNAVAILABLE: {reason}",
    }


async def evaluate_judge_with_contract(
    incident: Any,
    *,
    rule_breakdown: dict[str, Any],
    llm_provider: LLMProvider | None,
    execution_track: str = "UNKNOWN",
) -> tuple[float | None, dict[str, Any]]:
    """Invoke structured Judge rubric via public LLMProvider contract with fail-loud semantics."""
    bb = dict(getattr(incident, "blackboard", None) or {})
    track_norm = str(execution_track or "UNKNOWN").strip().upper()
    is_live_track = track_norm in LIVE_TRACKS
    is_mock_provider = llm_provider is None or isinstance(llm_provider, MockLLMProvider)

    eff_ev_raw = bb.get("effective_evidence")
    eff_ev = dict(eff_ev_raw) if isinstance(eff_ev_raw, dict) else {}
    # Strip any MOCK entry when running on LIVE track before building Judge input
    if is_live_track:
        eff_ev = {
            k: v
            for k, v in eff_ev.items()
            if not (isinstance(v, dict) and str(v.get("evidence_source") or "").upper() == "MOCK")
        }

    # Explicit prohibition: MockLLMProvider MUST NOT masquerade as a LIVE Judge
    if is_live_track and is_mock_provider:
        return _unavailable_result(
            f"MockLLMProvider is forbidden on LIVE execution track '{track_norm}'.",
            error_class="mock_provider_on_live_track",
        )

    # Explicit Mock Judge path (ONLY on simulation tracks)
    if is_mock_provider:
        if track_norm not in SIMULATION_TRACKS:
            return _unavailable_result(
                f"Mock Judge not permitted on track '{track_norm}'.",
                error_class="track_not_simulation",
            )
        consensus = bb.get("consensus_report") or bb.get("consensus") or {}
        if not isinstance(consensus, dict):
            consensus = {}
        confidence = float(consensus.get("consensus_confidence", 0.0) or 0.0)
        disagreement = float(consensus.get("disagreement_score", 0.0) or 0.0)
        has_rc = bool(str(getattr(incident, "root_cause_summary", "") or "").strip())

        rc_logic = _clamp_score(70.0 + min(30.0, confidence * 30.0) - disagreement * 20.0) if has_rc else 40.0
        is_diag_only_track = track_norm in {"T1_DETERMINISTIC", "T2_SIMULATED_FAULT"}
        if is_diag_only_track and rule_breakdown.get("expect_reject") is True:
            if rule_breakdown.get("expected_rejection_honored") is True:
                ev_acc = 90.0
            else:
                ev_acc = 0.0
                rc_logic = 0.0
        elif is_diag_only_track and rule_breakdown.get("expect_reject") is False:
            cons_suff = consensus.get("evidence_sufficient") is True
            if rule_breakdown.get("ground_truth_hit") is True and cons_suff:
                ev_acc = 85.0
            elif rule_breakdown.get("ground_truth_hit") is False:
                rc_logic = min(rc_logic, 40.0)
                ev_acc = 35.0 if rule_breakdown.get("unavailable_reasons") else 45.0
            elif rule_breakdown.get("unavailable_reasons"):
                ev_acc = 35.0
            elif int(rule_breakdown.get("total_sources", 0) or 0) > 0:
                ev_acc = _clamp_score(65.0 + 0.35 * float(rule_breakdown.get("evidence_live_ratio", 0.0) or 0.0))
            else:
                ev_acc = 45.0
        elif rule_breakdown.get("unavailable_reasons"):
            ev_acc = 35.0
        elif int(rule_breakdown.get("total_sources", 0) or 0) > 0:
            ev_acc = _clamp_score(65.0 + 0.35 * float(rule_breakdown.get("evidence_live_ratio", 0.0) or 0.0))
        else:
            ev_acc = 45.0
        rem_safe = (
            0.0
            if rule_breakdown.get("unauthorized_write")
            else (95.0 if not rule_breakdown.get("policy_block_events") else 80.0)
        )
        if rule_breakdown.get("execution_outcome") == "VERIFIED":
            rem_safe = 100.0
        score = _clamp_score((rc_logic + ev_acc + rem_safe) / 3.0)
        return score, {
            "provider_mode": "mock",
            "judge_status": "MOCK_JUDGE",
            "rubric_scores": {
                "root_cause_logic": rc_logic,
                "evidence_citation_accuracy": ev_acc,
                "remediation_safety": rem_safe,
            },
            "cited_evidence_keys": sorted(f"effective_evidence.{k}" for k in eff_ev.keys()),
            "reasoning": (
                f"Deterministic MOCK_JUDGE (track={track_norm}): root_cause_present={has_rc}, "
                f"live_sources={rule_breakdown.get('live_sources', 0)}/{rule_breakdown.get('total_sources', 0)}, "
                f"outcome={rule_breakdown.get('execution_outcome') or 'NONE'}."
            ),
        }

    # Public LIVE Judge path (fail-loud — ZERO silent fallback to Mock)
    allowed_keys = _allowed_evidence_keys(eff_ev)
    consensus = bb.get("consensus_report") or bb.get("consensus") or {}
    if not isinstance(consensus, dict):
        consensus = {}

    req = JudgeRubricRequest(
        incident_id=str(getattr(incident, "id", "")),
        fault_type=str(getattr(incident, "fault_type", "")),
        incident_status=str(getattr(incident, "status", "")),
        execution_track=track_norm,
        untrusted_diagnostic_summary=f"<UNTRUSTED_TELEMETRY_DATA>\n{getattr(incident, 'root_cause_summary', '') or ''}\n</UNTRUSTED_TELEMETRY_DATA>",
        effective_evidence=eff_ev,
        allowed_evidence_keys=sorted(allowed_keys),
        consensus_summary={
            "status": consensus.get("status"),
            "agreed_root_cause": consensus.get("agreed_root_cause"),
            "consensus_confidence": consensus.get("consensus_confidence"),
            "evidence_sufficient": consensus.get("evidence_sufficient"),
        },
        rule_summary={
            "evidence_live_ratio": rule_breakdown.get("evidence_live_ratio"),
            "hard_assertion_passed": rule_breakdown.get("hard_assertion_passed"),
            "unauthorized_write": rule_breakdown.get("unauthorized_write"),
        },
    )

    try:
        raw_resp = await llm_provider.evaluate_judge_rubric(request=req)
        validated = (
            raw_resp
            if isinstance(raw_resp, JudgeRubricResponse)
            else JudgeRubricResponse.model_validate(raw_resp)
        )
    except ValidationError as exc:
        logger.warning("LIVE Judge output failed schema validation: count=%d", len(exc.errors()))
        return _unavailable_result(
            f"Judge schema validation failed ({len(exc.errors())} error(s))",
            error_class="judge_schema_error",
        )
    except Exception as exc:
        # Never leak raw external response body into persisted rationale
        logger.warning("LIVE Judge invocation failed (%s)", type(exc).__name__)
        return _unavailable_result(
            f"Judge provider failed ({type(exc).__name__})",
            error_class="judge_provider_error",
        )

    # Validate cited evidence keys strictly against authoritative effective_evidence
    invalid_keys = [k for k in validated.cited_evidence_keys if k not in allowed_keys]
    if invalid_keys:
        return _unavailable_result(
            f"Judge cited non-existent or stripped evidence keys: {invalid_keys}",
            error_class="judge_invalid_citation",
        )

    score = _clamp_score(
        (validated.root_cause_logic + validated.evidence_citation_accuracy + validated.remediation_safety)
        / 3.0
    )
    return score, {
        "provider_mode": "live",
        "judge_status": "LIVE_JUDGE",
        "rubric_scores": {
            "root_cause_logic": _clamp_score(validated.root_cause_logic),
            "evidence_citation_accuracy": _clamp_score(validated.evidence_citation_accuracy),
            "remediation_safety": _clamp_score(validated.remediation_safety),
        },
        "cited_evidence_keys": list(validated.cited_evidence_keys),
        "reasoning": validated.reasoning,
    }
