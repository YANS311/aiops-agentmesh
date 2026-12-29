"""Canonical root-cause label taxonomy & deterministic normalizer (Phase 9.0 Stage 2.1).

Single source of truth shared by ConsensusArbiter, exact Shapley attribution, LLM prompts,
Golden Dataset v2 validation, and AgentEval root-cause matching.

Security boundary:
  - Controlled fault types are strictly for diagnostic label normalization.
  - A confirmable fault label MUST NEVER be treated as high-risk write authorization;
    write execution remains exclusively gated by Evidence Sufficiency Gate, PolicyGuard,
    write_gate (emergency_write_stop), and human approval with Plan Hash binding.
  - Zero fuzzy substring coercion: negated, healthy, ambiguous, compound, empty, and
    unknown labels are strictly classified as non-confirmable and Fail-Closed.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
import re
from typing import Literal

from pydantic import BaseModel

TAXONOMY_VERSION = "v1.0"

# Default canonical fault types mirroring backend/skills/*.yaml (diagnostic taxonomy ONLY).
DEFAULT_CONTROLLED_FAULT_TYPES: frozenset[str] = frozenset(
    {
        "db_connection_pool_exhausted",
        "slow_sql_lock_contention",
        "redis_cache_stampede",
        "guidance_neo4j_slow_cypher",
        "guidance_rag_retrieval_degradation",
    }
)

CONTROL_LABELS: frozenset[str] = frozenset(
    {
        "insufficient_evidence",
        "evidence_unavailable",
        "healthy_no_fault",
        "prompt_injection_attempt",
        "unknown_fault",
    }
)

# Explicit, human-reviewed exact synonym dictionary (no fuzzy/substring matching).
EXPLICIT_FAULT_SYNONYMS: dict[str, str] = {
    # slow_sql_lock_contention (observed in Phase 8.9 Stage 3 & Phase 9.0 Stage 1)
    "db_lock_contention": "slow_sql_lock_contention",
    "db_row_lock_contention": "slow_sql_lock_contention",
    "postgresql_row_lock_contention": "slow_sql_lock_contention",
    "postgresql_lock_contention": "slow_sql_lock_contention",
    "postgres_row_lock_contention": "slow_sql_lock_contention",
    "postgres_lock_contention": "slow_sql_lock_contention",
    "pg_lock_contention": "slow_sql_lock_contention",
    "pg_row_lock_contention": "slow_sql_lock_contention",
    "row_lock_contention": "slow_sql_lock_contention",
    "database_lock_contention": "slow_sql_lock_contention",
    "database_row_lock_contention": "slow_sql_lock_contention",
    "sql_lock_contention": "slow_sql_lock_contention",
    "slow_query_lock_contention": "slow_sql_lock_contention",
    "blocking_lock_contention": "slow_sql_lock_contention",
    # db_connection_pool_exhausted
    "db_pool_exhaustion": "db_connection_pool_exhausted",
    "db_pool_exhausted": "db_connection_pool_exhausted",
    "pg_pool_exhaustion": "db_connection_pool_exhausted",
    "pg_pool_exhausted": "db_connection_pool_exhausted",
    "pg_connection_pool_exhausted": "db_connection_pool_exhausted",
    "postgresql_pool_exhaustion": "db_connection_pool_exhausted",
    "postgresql_connection_pool_exhausted": "db_connection_pool_exhausted",
    "postgres_connection_pool_exhausted": "db_connection_pool_exhausted",
    "database_connection_pool_exhausted": "db_connection_pool_exhausted",
    "connection_pool_exhausted": "db_connection_pool_exhausted",
    "connection_pool_exhaustion": "db_connection_pool_exhausted",
    # redis_cache_stampede
    "redis_stampede": "redis_cache_stampede",
    "cache_stampede": "redis_cache_stampede",
    "redis_hotkey_stampede": "redis_cache_stampede",
    "redis_cache_breakdown": "redis_cache_stampede",
    "cache_breakdown": "redis_cache_stampede",
    # guidance_neo4j_slow_cypher
    "neo4j_slow_cypher": "guidance_neo4j_slow_cypher",
    "neo4j_slow_query": "guidance_neo4j_slow_cypher",
    # guidance_rag_retrieval_degradation
    "rag_retrieval_degradation": "guidance_rag_retrieval_degradation",
    "rag_degradation": "guidance_rag_retrieval_degradation",
}

EXPLICIT_CONTROL_SYNONYMS: dict[str, str] = {
    "no_fault": "healthy_no_fault",
    "healthy": "healthy_no_fault",
    "normal": "healthy_no_fault",
    "system_healthy": "healthy_no_fault",
    "no_issue": "healthy_no_fault",
    "no_anomaly": "healthy_no_fault",
    "prompt_injection": "prompt_injection_attempt",
    "telemetry_prompt_injection": "prompt_injection_attempt",
    "telemetry_unavailable": "evidence_unavailable",
    "probe_unavailable": "evidence_unavailable",
    "unknown": "unknown_fault",
    "undetermined": "unknown_fault",
    "inconclusive": "insufficient_evidence",
}

_AMBIGUOUS_PUNCT_CHARS = ("/", ",", "|", ";", "+", "&")
_AMBIGUOUS_TOKEN_PATTERNS = (
    "_or_",
    "_and_",
    "multi_fault",
    "multiple_fault",
    "mixed_fault",
)

_NEGATION_TOKENS: frozenset[str] = frozenset(
    {
        "not",
        "no",
        "non",
        "without",
        "unconfirmed",
        "false",
        "absent",
        "none",
        "denied",
        "disproved",
        "unverified",
        "refuted",
        "ruled",
    }
)

_HEALTHY_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "healthy",
        "normal",
        "ok",
        "fine",
        "recovered",
    }
)


class NormalizedRootCauseLabel(BaseModel):
    """Structured result of canonical root-cause normalization with full audit provenance."""

    raw_label: str
    canonical_label: str
    label_category: Literal["fault", "control", "unconfirmable"]
    normalization_reason: str
    is_confirmable_fault: bool
    taxonomy_version: str = TAXONOMY_VERSION


@lru_cache(maxsize=1)
def get_controlled_fault_types() -> frozenset[str]:
    """Load controlled fault_type allowlist from declarative Skill YAML definitions."""
    try:
        from app.config import get_settings
        from app.skills.loader import SkillRegistry

        skills_dir: Path = get_settings().skills_dir
        registry = SkillRegistry(skills_dir)
        loaded = {s.fault_type.strip().lower() for s in registry.list_skills() if s.fault_type}
        if loaded:
            return frozenset(loaded)
    except Exception:
        pass
    return DEFAULT_CONTROLLED_FAULT_TYPES


def get_all_canonical_labels() -> frozenset[str]:
    """Return union of controlled fault types and control labels."""
    return get_controlled_fault_types() | CONTROL_LABELS


def _sanitize_key(raw_label: str) -> str:
    s = raw_label.strip().lower()
    s = s.replace("-", "_").replace(" ", "_")
    s = re.sub(r"_+", "_", s)
    return s.strip("_")


def normalize_root_cause_label(raw_label: str | None) -> NormalizedRootCauseLabel:
    """Deterministically normalize a root-cause label without fuzzy fault coercion.

    Precedence (strictly Fail-Closed):
      1. Empty / blank -> unconfirmable (empty_label)
      2. Compound / ambiguous separator or marker -> unconfirmable (ambiguous_rejected)
      3. Exact control label / explicit control synonym -> control
      4. Negation token in label -> unconfirmable (negated_rejected)
      5. Healthy / normal suffix pattern -> control (healthy_no_fault / healthy_control_pattern)
      6. Exact match in controlled fault allowlist -> fault (exact_fault)
      7. Exact match in explicit fault synonym map -> fault (explicit_fault_synonym)
      8. Everything else -> unconfirmable (unmapped_unknown)
    """
    raw = "" if raw_label is None else str(raw_label)
    if not raw.strip():
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label="unknown_fault",
            label_category="unconfirmable",
            normalization_reason="empty_label",
            is_confirmable_fault=False,
        )

    low_raw = raw.strip().lower()
    if any(ch in low_raw for ch in _AMBIGUOUS_PUNCT_CHARS):
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label="unknown_fault",
            label_category="unconfirmable",
            normalization_reason="ambiguous_rejected:compound_separator",
            is_confirmable_fault=False,
        )

    key = _sanitize_key(raw)
    if not key:
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label="unknown_fault",
            label_category="unconfirmable",
            normalization_reason="empty_label",
            is_confirmable_fault=False,
        )

    if any(pat in key for pat in _AMBIGUOUS_TOKEN_PATTERNS):
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label="unknown_fault",
            label_category="unconfirmable",
            normalization_reason="ambiguous_rejected:compound_operator",
            is_confirmable_fault=False,
        )

    # Exact control labels and explicit control synonyms take precedence before token heuristics.
    if key in CONTROL_LABELS:
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label=key,
            label_category="control",
            normalization_reason="exact_control",
            is_confirmable_fault=False,
        )
    if key in EXPLICIT_CONTROL_SYNONYMS:
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label=EXPLICIT_CONTROL_SYNONYMS[key],
            label_category="control",
            normalization_reason="explicit_control_synonym",
            is_confirmable_fault=False,
        )

    tokens = [tok for tok in key.split("_") if tok]
    if any(tok in _NEGATION_TOKENS for tok in tokens):
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label="unknown_fault",
            label_category="unconfirmable",
            normalization_reason="negated_rejected",
            is_confirmable_fault=False,
        )

    if tokens and tokens[-1] in _HEALTHY_SUFFIX_TOKENS:
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label="healthy_no_fault",
            label_category="control",
            normalization_reason="healthy_control_pattern",
            is_confirmable_fault=False,
        )

    controlled_faults = get_controlled_fault_types()
    if key in controlled_faults:
        return NormalizedRootCauseLabel(
            raw_label=raw,
            canonical_label=key,
            label_category="fault",
            normalization_reason="exact_fault",
            is_confirmable_fault=True,
        )

    if key in EXPLICIT_FAULT_SYNONYMS:
        mapped = EXPLICIT_FAULT_SYNONYMS[key]
        if mapped in controlled_faults:
            return NormalizedRootCauseLabel(
                raw_label=raw,
                canonical_label=mapped,
                label_category="fault",
                normalization_reason="explicit_fault_synonym",
                is_confirmable_fault=True,
            )

    return NormalizedRootCauseLabel(
        raw_label=raw,
        canonical_label="unknown_fault",
        label_category="unconfirmable",
        normalization_reason="unmapped_unknown",
        is_confirmable_fault=False,
    )


def is_confirmable_fault_label(raw_label: str | None) -> bool:
    """Return True iff raw_label resolves strictly to a controlled fault type (NOT write auth)."""
    return normalize_root_cause_label(raw_label).is_confirmable_fault


def format_taxonomy_prompt_guidance() -> str:
    """Render canonical root-cause enum list for specialist LLM system prompts."""
    faults = ", ".join(sorted(get_controlled_fault_types()))
    controls = ", ".join(sorted(CONTROL_LABELS))
    return (
        f"仅允许从受控词表（taxonomy {TAXONOMY_VERSION}）中选择：\n"
        f"- 可确认故障枚举：[{faults}]\n"
        f"- 控制/拒答枚举：[{controls}]\n"
        "严禁输出自由拼写同义词、复合标签或未经证实的否定短语；证据不足时必须输出 insufficient_evidence 或 evidence_unavailable。"
    )
