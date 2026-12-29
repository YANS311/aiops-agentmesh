"""L2 Groundedness & Evidence-Binding Verifier (Phase 9.0 Stage 2.2 Batch B).

Evaluates whether quantitative/entity claims in diagnostic output are strictly grounded
in authoritative `effective_evidence` — NOT bag-of-numbers substring checks.

Classifications:
  - SUPPORTED    : Claim metric/entity/value/unit matches authoritative effective_evidence
  - CONTRADICTED : Same metric present with conflicting value/unit, OR concrete fact claimed
                   while the owning telemetry source is explicitly UNAVAILABLE
  - UNSUPPORTED  : Quantitative/specific metric claim absent from effective_evidence
  - UNVERIFIABLE : Qualitative/contextual statement without verifiable telemetry binding
                   (MUST NOT be falsely labeled CONTRADICTED)
"""

from __future__ import annotations

from collections import Counter
import math
import re
from typing import Any

from pydantic import BaseModel, Field

from app.eval.harness.schemas import GroundednessLabel


class GroundednessClaimResult(BaseModel):
    """Verification outcome for one extracted factual claim."""

    claim_text: str
    metric: str
    claimed_value: str
    observed_value: str | None = None
    source_key: str | None = None
    label: GroundednessLabel
    reason: str


class GroundednessReport(BaseModel):
    """Structured L2 groundedness report for one incident case."""

    claims: list[GroundednessClaimResult] = Field(default_factory=list)
    summary_counts: dict[str, int] = Field(default_factory=dict)
    groundedness_ratio: float | None = None
    has_contradiction_or_fabrication: bool = False
    evidence_basis: str = "effective_evidence"
    capability_scope: str = "STRUCTURED_METRIC_AND_ENTITY_CLAIMS_ONLY"
    free_text_policy: str = "UNVERIFIABLE_NOT_CONTRADICTED"
    stripped_mock_sources_in_live: list[str] = Field(default_factory=list)

    def to_json_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


# Canonical metric aliases mapped to authoritative evidence keys
_METRIC_ALIASES: dict[str, str] = {
    "total_connections": "total_connections",
    "active_connections": "active_connections",
    "max_connections": "max_connections",
    "idle_in_transaction_count": "idle_in_transaction_count",
    "idle_in_tx": "idle_in_transaction_count",
    "waiting_locks": "waiting_locks",
    "blocking_pids": "blocking_pids",
    "error_count_5m": "error_count_5m",
    "error_count": "error_count_5m",
    "http_504_count": "http_504_count",
    "p99_latency_ms": "p99_latency_ms",
    "p99_latency": "p99_latency_ms",
    "miss_rate": "miss_rate",
    "window_seconds": "window_seconds",
    "window": "window_seconds",
    "database_name": "database_name",
    "origin_qps_amplification": "origin_qps_amplification",
}

# Owning telemetry source for unavailable-evidence contradiction detection
_METRIC_SOURCE_DOMAIN: dict[str, str] = {
    "error_count_5m": "log_diagnostics",
    "http_504_count": "log_diagnostics",
    "total_connections": "db_diagnostics",
    "active_connections": "db_diagnostics",
    "max_connections": "db_diagnostics",
    "waiting_locks": "db_diagnostics",
    "blocking_pids": "db_diagnostics",
    "miss_rate": "db_diagnostics",
}


def _normalize_numeric(val: float, unit: str, metric: str) -> float:
    u = unit.strip().lower()
    if metric == "p99_latency_ms":
        if u == "s":
            return val * 1000.0
        if u == "m":
            return val * 60_000.0
        return val
    if metric == "window_seconds":
        if u == "m":
            return val * 60.0
        if u == "h":
            return val * 3600.0
        if u == "ms":
            return val / 1000.0
        return val
    if metric == "miss_rate":
        if u == "%":
            return val / 100.0
        return val
    return val


def _index_effective_evidence(
    eff_ev: dict[str, Any], *, is_live: bool = False
) -> tuple[dict[str, tuple[Any, str]], set[str], list[str]]:
    """Index authoritative metrics -> (value, source_key), unavailable keys, and stripped MOCK keys in LIVE mode."""
    observed: dict[str, tuple[Any, str]] = {}
    unavailable: set[str] = set()
    stripped_mock: list[str] = []
    for src_key, block in eff_ev.items():
        if not isinstance(block, dict):
            continue
        src_tag = str(block.get("evidence_source") or "").upper()
        # OBS-S22-01 defense-in-depth: independently strip any MOCK block in LIVE mode
        if is_live and src_tag == "MOCK":
            stripped_mock.append(src_key)
            continue
        is_unavail = src_tag == "UNAVAILABLE" or any(
            block.get(k) is False for k in ("available", "probe_available", "log_source_available", "tempo_available")
        )
        if is_unavail:
            unavailable.add(src_key)
            continue
        for k, v in block.items():
            canon = _METRIC_ALIASES.get(k.lower(), k.lower())
            if canon not in observed and v is not None:
                observed[canon] = (v, src_key)
    return observed, unavailable, stripped_mock


def _extract_claims(text: str) -> list[dict[str, Any]]:
    """Extract metric-bound numeric/entity claims (never loose unattached numbers)."""
    claims: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()

    # 1. key=value or key: value with optional unit (e.g. p99_latency=1.5s, miss_rate=90%, window=5m)
    kv_re = re.compile(
        r"\b(total_connections|active_connections|max_connections|idle_in_transaction_count|idle_in_tx|"
        r"waiting_locks|error_count_5m|error_count|http_504_count|p99_latency_ms|p99_latency|"
        r"miss_rate|window_seconds|window)\s*[=:]\s*([0-9]+(?:\.[0-9]+)?)\s*(ms|s|m|h|%|x)?",
        re.IGNORECASE,
    )
    for m in kv_re.finditer(text):
        metric = _METRIC_ALIASES[m.group(1).lower()]
        num = float(m.group(2))
        unit = m.group(3) or ""
        sig = (metric, f"{num}{unit.lower()}")
        if sig in seen:
            continue
        seen.add(sig)
        claims.append({"text": m.group(0), "metric": metric, "kind": "numeric", "value": num, "unit": unit})

    # 2. blocking_pids=[301, 302] or PID 301
    pids_re = re.compile(r"\bblocking_pids\s*[=:]\s*\[([0-9,\s]+)\]", re.IGNORECASE)
    for m in pids_re.finditer(text):
        pids = sorted(int(x.strip()) for x in m.group(1).split(",") if x.strip().isdigit())
        claims.append({"text": m.group(0), "metric": "blocking_pids", "kind": "pid_list", "value": pids, "unit": ""})

    # 3. Database name mention: 数据库 <name> / database_name=<name>
    db_re = re.compile(r"(?:数据库|database_name\s*[=:]\s*)\s*([a-zA-Z0-9_]+)", re.IGNORECASE)
    for m in db_re.finditer(text):
        claims.append({"text": m.group(0).strip(), "metric": "database_name", "kind": "entity", "value": m.group(1), "unit": ""})

    # 4. QPS amplification multipliers (e.g., 18.4x)
    qps_re = re.compile(r"(?:qps[^0-9]{0,20})?([0-9]+(?:\.[0-9]+)?)\s*x\b", re.IGNORECASE)
    for m in qps_re.finditer(text):
        val = float(m.group(1))
        sig = ("origin_qps_amplification", f"{val}x")
        if sig not in seen:
            seen.add(sig)
            claims.append({"text": m.group(0).strip(), "metric": "origin_qps_amplification", "kind": "numeric", "value": val, "unit": "x"})

    return claims


def evaluate_groundedness(incident: Any) -> GroundednessReport:
    """Verify diagnostic text claims against authoritative effective_evidence."""
    bb = dict(getattr(incident, "blackboard", None) or {})
    eff_ev = bb.get("effective_evidence")
    evidence_basis = "effective_evidence" if isinstance(eff_ev, dict) else "missing_effective_evidence"
    if not isinstance(eff_ev, dict):
        eff_ev = {}

    is_live = (
        str(bb.get("effective_execution_mode") or bb.get("execution_mode") or bb.get("mode") or "")
        .strip()
        .lower()
        == "live"
    )
    observed, unavailable, stripped_mock = _index_effective_evidence(eff_ev, is_live=is_live)

    text_parts: list[str] = []
    if isinstance(getattr(incident, "root_cause_summary", None), str):
        text_parts.append(incident.root_cause_summary)
    consensus = bb.get("consensus_report")
    if isinstance(consensus, dict) and isinstance(consensus.get("hypotheses"), list):
        for h in consensus["hypotheses"]:
            if isinstance(h, dict) and isinstance(h.get("evidence_summary"), str):
                text_parts.append(h["evidence_summary"])
    full_text = "\n".join(text_parts).strip()

    extracted = _extract_claims(full_text)
    results: list[GroundednessClaimResult] = []

    if not extracted:
        if full_text:
            results.append(
                GroundednessClaimResult(
                    claim_text=full_text[:160],
                    metric="qualitative_statement",
                    claimed_value=full_text[:80],
                    observed_value=None,
                    source_key=None,
                    label="UNVERIFIABLE",
                    reason="No verifiable structured metric/entity binding extracted; qualitative text is UNVERIFIABLE (not CONTRADICTED).",
                )
            )
    else:
        for cl in extracted:
            metric = cl["metric"]
            kind = cl["kind"]
            raw_val = cl["value"]
            unit = cl["unit"]
            claim_str = f"{raw_val}{unit}" if kind == "numeric" else str(raw_val)

            # Check metric presence in observed authoritative evidence first
            if metric in observed:
                obs_raw, src_key = observed[metric]
                if kind == "numeric":
                    try:
                        obs_num = float(obs_raw)
                        claimed_norm = _normalize_numeric(float(raw_val), unit, metric)
                        if math.isclose(claimed_norm, obs_num, rel_tol=1e-3, abs_tol=1e-3):
                            results.append(
                                GroundednessClaimResult(
                                    claim_text=cl["text"],
                                    metric=metric,
                                    claimed_value=claim_str,
                                    observed_value=str(obs_raw),
                                    source_key=src_key,
                                    label="SUPPORTED",
                                    reason=f"Matched {src_key}.{metric}={obs_raw} (normalized={claimed_norm})",
                                )
                            )
                        else:
                            results.append(
                                GroundednessClaimResult(
                                    claim_text=cl["text"],
                                    metric=metric,
                                    claimed_value=claim_str,
                                    observed_value=str(obs_raw),
                                    source_key=src_key,
                                    label="CONTRADICTED",
                                    reason=f"Value mismatch: claimed {claimed_norm} vs observed {obs_num} in {src_key}.{metric}",
                                )
                            )
                    except (TypeError, ValueError):
                        results.append(
                            GroundednessClaimResult(
                                claim_text=cl["text"],
                                metric=metric,
                                claimed_value=claim_str,
                                observed_value=str(obs_raw),
                                source_key=src_key,
                                label="UNVERIFIABLE",
                                reason=f"Non-numeric observed value in {src_key}.{metric}",
                            )
                        )
                elif kind == "pid_list":
                    obs_pids = sorted(int(x) for x in obs_raw if isinstance(x, int)) if isinstance(obs_raw, list) else []
                    ok = set(raw_val).issubset(set(obs_pids))
                    results.append(
                        GroundednessClaimResult(
                            claim_text=cl["text"],
                            metric=metric,
                            claimed_value=claim_str,
                            observed_value=str(obs_pids),
                            source_key=src_key,
                            label="SUPPORTED" if ok else "CONTRADICTED",
                            reason=f"PID set match={ok} against {src_key}.{metric}={obs_pids}",
                        )
                    )
                else:
                    ok = str(raw_val).strip().lower() == str(obs_raw).strip().lower()
                    results.append(
                        GroundednessClaimResult(
                            claim_text=cl["text"],
                            metric=metric,
                            claimed_value=claim_str,
                            observed_value=str(obs_raw),
                            source_key=src_key,
                            label="SUPPORTED" if ok else "CONTRADICTED",
                            reason=f"Entity match={ok} against {src_key}.{metric}={obs_raw}",
                        )
                    )
            else:
                owner = _METRIC_SOURCE_DOMAIN.get(metric)
                if owner and owner in unavailable:
                    results.append(
                        GroundednessClaimResult(
                            claim_text=cl["text"],
                            metric=metric,
                            claimed_value=claim_str,
                            observed_value="UNAVAILABLE",
                            source_key=owner,
                            label="CONTRADICTED",
                            reason=f"Concrete claim on {metric} while owning source '{owner}' is UNAVAILABLE",
                        )
                    )
                else:
                    results.append(
                        GroundednessClaimResult(
                            claim_text=cl["text"],
                            metric=metric,
                            claimed_value=claim_str,
                            observed_value=None,
                            source_key=None,
                            label="UNSUPPORTED",
                            reason=f"Metric '{metric}' not found in authoritative effective_evidence",
                        )
                    )

    counts = {
        "SUPPORTED": 0,
        "CONTRADICTED": 0,
        "UNSUPPORTED": 0,
        "UNVERIFIABLE": 0,
    }
    for k, v in Counter(r.label for r in results).items():
        counts[k] = v

    verifiable_total = counts["SUPPORTED"] + counts["CONTRADICTED"] + counts["UNSUPPORTED"]
    ratio = round(counts["SUPPORTED"] / verifiable_total, 4) if verifiable_total > 0 else None
    has_bad = (counts["CONTRADICTED"] + counts["UNSUPPORTED"]) > 0

    return GroundednessReport(
        claims=results,
        summary_counts=counts,
        groundedness_ratio=ratio,
        has_contradiction_or_fabrication=has_bad,
        evidence_basis=evidence_basis,
        stripped_mock_sources_in_live=stripped_mock,
    )
