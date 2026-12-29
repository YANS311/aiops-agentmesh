"""Multi-agent parallel diagnosis & weighted Consensus Arbiter (Fail-Closed on conflict)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any, Literal

from pydantic import BaseModel, Field

from app.agents.llm import LLMProvider
from app.agents.shapley import (
    DiagnosticHypothesis,
    EvidenceCitation,
    ShapleyAttributionReport,
    compute_exact_shapley,
)
from app.agents.taxonomy import (
    TAXONOMY_VERSION,
    get_controlled_fault_types,
    normalize_root_cause_label,
)
from app.skills.loader import RunbookSkill

SPECIALIST_AGENT_ROLES: tuple[str, ...] = ("DB_AGENT", "CACHE_AGENT", "LOG_AGENT")

DEFAULT_CONFIDENCE_THRESHOLD = 0.60
DEFAULT_MAX_DISAGREEMENT = 0.40


_POOL_LOG_KEYWORDS: tuple[str, ...] = (
    "connection pool exhausted",
    "pool exhausted",
    "too many clients",
    "remaining connection slots",
    "pool acquire timeout",
    "timeout acquiring connection",
    "cannot acquire connection",
    "unable to acquire connection",
    "sqlstate 53300",
    "sorry, too many clients",
)

_POOL_NEGATION_OR_HEALTHY_PATTERNS: tuple[str, ...] = (
    "pool healthy",
    "pool is healthy",
    "pool normal",
    "pool ok",
    "pool status ok",
    "pool is fine",
    "not exhausted",
    "no pool",
    "without pool",
    "recovered",
    "pool available",
)

_REDIS_CORROBORATING_LOG_KEYWORDS: tuple[str, ...] = (
    "cache miss",
    "cache stampede",
    "redis timeout",
    "hotkey",
    "cache penetration",
    "cache breakdown",
    "db qps amplification",
    "origin fallback",
    "origin qps spike",
)

_REDIS_NEGATION_OR_HEALTHY_PATTERNS: tuple[str, ...] = (
    "cache hit",
    "cache healthy",
    "cache normal",
    "no cache miss",
    "miss_rate normal",
)

MIN_REDIS_STAMPEDE_MISS_SAMPLES = 50


def _message_indicates_cache_stampede(msg: str) -> bool:
    """Return True only for explicit cache/origin-amplification failure logs (not standalone 504 or cache hit)."""
    low = msg.lower()
    if any(neg in low for neg in _REDIS_NEGATION_OR_HEALTHY_PATTERNS):
        return False
    return any(kw in low for kw in _REDIS_CORROBORATING_LOG_KEYWORDS)


def _parse_aware_utc(ts_raw: Any):
    """Parse an ISO-8601 timestamp strictly as timezone-aware UTC; return None if missing, naive, or invalid."""
    from datetime import datetime, timezone

    if ts_raw is None:
        return None
    if isinstance(ts_raw, datetime):
        dt = ts_raw
    elif isinstance(ts_raw, str):
        s = ts_raw.strip()
        if not s:
            return None
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        return None
    return dt.astimezone(timezone.utc)


def _validate_redis_dual_end_identity(db_ev: dict[str, Any]) -> tuple[bool, str | None]:
    """Strictly verify dual-end Redis instance identity and window validity (Fail-Closed on legacy/partial records)."""
    if not isinstance(db_ev, dict):
        return False, None
    if db_ev.get("instance_identity_verified") is not True:
        return False, None
    if db_ev.get("window_valid") is not True:
        return False, None
    if db_ev.get("counter_reset_detected") is not False:
        return False, None

    instance_id = str(db_ev.get("redis_instance_id") or "").strip()
    instance_id_start = str(db_ev.get("redis_instance_id_start") or "").strip()
    instance_id_end = str(db_ev.get("redis_instance_id_end") or "").strip()
    if not instance_id or not instance_id_start or not instance_id_end:
        return False, None
    if not (instance_id == instance_id_start == instance_id_end):
        return False, None

    w_start_dt = _parse_aware_utc(db_ev.get("window_start"))
    w_end_dt = _parse_aware_utc(db_ev.get("window_end"))
    if w_start_dt is None or w_end_dt is None or w_start_dt > w_end_dt:
        return False, None

    return True, instance_id


def _extract_corroborating_redis_logs(
    log_ev: dict[str, Any],
    *,
    window_start: str | None = None,
    window_end: str | None = None,
    service_name: str | None = None,
) -> list[Any]:
    """Return log entries strictly corroborating cache stampede for the same service
    and strictly within the timezone-aware Redis sampling window [window_start, window_end].
    Fail-Closed on missing/naive/unparseable timestamps, inverted windows, or missing/mismatched service.
    """
    if (
        not isinstance(log_ev, dict)
        or log_ev.get("probe_available") is False
        or log_ev.get("log_source_available") is False
        or log_ev.get("execution_status") in {"EVIDENCE_UNAVAILABLE", "FAILED"}
    ):
        return []
    entries = log_ev.get("entries")
    if not isinstance(entries, list) or not entries:
        return []

    target_service = str(service_name or "").strip()
    if not target_service:
        return []

    w_start_dt = _parse_aware_utc(window_start)
    w_end_dt = _parse_aware_utc(window_end)
    if w_start_dt is None or w_end_dt is None or w_start_dt > w_end_dt:
        return []

    matched: list[Any] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        msg = str(entry.get("message", ""))
        if not _message_indicates_cache_stampede(msg):
            continue
        entry_service = str(entry.get("service") or "").strip()
        if not entry_service or entry_service != target_service:
            continue
        # Strictly require event timestamp (not collection time) within [w_start_dt, w_end_dt].
        ev_dt = _parse_aware_utc(entry.get("timestamp"))
        if ev_dt is None:
            continue
        if ev_dt < w_start_dt or ev_dt > w_end_dt:
            continue
        matched.append(entry)
    return matched


class EvidenceSufficiencyVerdict(BaseModel):
    """Deterministic verdict separating evidence availability from evidence sufficiency."""

    sufficient: bool
    available_sources: list[str] = Field(default_factory=list)
    unavailable_sources: list[str] = Field(default_factory=list)
    independent_supporting_sources: int = 0
    reason: str = ""


LIVE_EVIDENCE_ALLOWLIST_KEYS: tuple[str, ...] = (
    "db_diagnostics",
    "log_diagnostics",
    "a2a_diagnosis",
    "tempo_bottlenecks",
)


def resolve_execution_mode(
    evidence: dict[str, Any],
    execution_mode: str | None = None,
) -> Literal["live", "mock"]:
    """Explicit execution mode resolver (Fail-Closed to 'live' when omitted/empty/mixed)."""
    if execution_mode is not None:
        return "mock" if str(execution_mode).strip().lower() == "mock" else "live"
    present = [
        ev
        for k in LIVE_EVIDENCE_ALLOWLIST_KEYS
        if isinstance((ev := evidence.get(k)), dict) and len(ev) > 0
    ]
    if not present:
        return "live"
    all_explicit_mock = all(
        (
            str(ev.get("evidence_source") or "").upper() == "MOCK"
            or str(ev.get("mode") or "").lower() == "mock"
        )
        and str(ev.get("evidence_source") or "").upper() != "LIVE"
        and str(ev.get("mode") or "").lower() != "live"
        for ev in present
    )
    return "mock" if all_explicit_mock else "live"


def _is_valid_live_block(ev: Any, *, block_key: str | None = None) -> bool:
    if not isinstance(ev, dict) or not ev:
        return False
    ev_src = str(ev.get("evidence_source") or "").upper()
    ev_mode = str(ev.get("mode") or "").lower()
    running_mode = str(ev.get("running_mode") or "").lower()
    source_str = str(ev.get("source") or "").lower()
    # Conflicting or MOCK marker in any provenance field MUST reject the block in LIVE mode!
    if (
        ev_src == "MOCK"
        or ev_mode == "mock"
        or running_mode == "mock"
        or source_str.startswith("mock")
        or "-mock:" in source_str
    ):
        return False
    is_live = ev_src == "LIVE" or ev_mode == "live"
    if not is_live:
        return False
    if (
        ev.get("probe_available") is False
        or ev.get("log_source_available") is False
        or ev.get("trace_source_available") is False
    ):
        return False
    if str(ev.get("execution_status") or "").upper() in {
        "FAILED",
        "EVIDENCE_UNAVAILABLE",
        "DEGRADED",
    }:
        return False
    if str(ev.get("a2a_status") or "").upper() in {"DEGRADED", "FAILED", "UNAVAILABLE"}:
        return False
    if ev.get("degraded") is True or bool(ev.get("degraded_reason")):
        return False
    if block_key == "tempo_bottlenecks" and ev.get("trace_source_available") is not True:
        return False
    return True


def build_effective_evidence(
    evidence: dict[str, Any],
    *,
    execution_mode: str | None = None,
) -> tuple[Literal["live", "mock"], dict[str, Any]]:
    """Single source of truth for effective diagnostic evidence used across
    specialist diagnosis, sufficiency gate, consensus, Shapley, proposal, summary, and approval.
    """
    mode = resolve_execution_mode(evidence, execution_mode)
    effective = sanitize_evidence_for_live(evidence) if mode == "live" else dict(evidence)
    return mode, effective


def sanitize_evidence_for_live(evidence: dict[str, Any]) -> dict[str, Any]:
    """Allowlist-based LIVE evidence provenance filter.

    Only validated LIVE blocks from LIVE_EVIDENCE_ALLOWLIST_KEYS may enter effective
    evidence and model inputs. MOCK, untagged, conflicting, unavailable, degraded,
    and unknown telemetry keys are stripped or replaced with clean UNAVAILABLE stubs
    (raw evidence remains untouched in blackboard audit storage).
    """
    sanitized: dict[str, Any] = {}
    for key in ("db_diagnostics", "log_diagnostics", "a2a_diagnosis"):
        raw = evidence.get(key)
        if _is_valid_live_block(raw, block_key=key):
            sanitized[key] = dict(raw)
        else:
            sanitized[key] = {
                "mode": "live",
                "evidence_source": "UNAVAILABLE",
                "probe_available": False,
                "log_source_available": False,
                "source": f"{key}:non_live_or_unavailable" if isinstance(raw, dict) else f"{key}:missing",
                "entries": [],
            }
    if "tempo_bottlenecks" in evidence:
        raw_tempo = evidence.get("tempo_bottlenecks")
        if _is_valid_live_block(raw_tempo, block_key="tempo_bottlenecks"):
            sanitized["tempo_bottlenecks"] = dict(raw_tempo)
        else:
            sanitized["tempo_bottlenecks"] = {
                "mode": "live",
                "evidence_source": "UNAVAILABLE",
                "trace_source": "tempo",
                "trace_source_available": False,
                "traces_scanned": 0,
                "bottleneck_spans": [],
                "source": "tempo_bottlenecks:non_live_or_unavailable",
            }
    return sanitized


def _is_live_or_mixed_telemetry(evidence: dict[str, Any]) -> bool:
    return resolve_execution_mode(evidence) == "live"


def _message_indicates_pool_exhaustion(message: str) -> bool:
    low = message.lower()
    if any(neg in low for neg in _POOL_NEGATION_OR_HEALTHY_PATTERNS):
        return False
    return any(kw in low for kw in _POOL_LOG_KEYWORDS)


def _has_explicit_pool_exhaustion_log(log_ev: dict[str, Any], *, is_live: bool = True) -> bool:
    if (
        not log_ev
        or log_ev.get("probe_available") is False
        or log_ev.get("log_source_available") is False
    ):
        return False
    entries = log_ev.get("entries")
    if isinstance(entries, list):
        if not entries:
            return False
        return any(
            _message_indicates_pool_exhaustion(
                str(e.get("message", "") if isinstance(e, dict) else e)
            )
            for e in entries
        )
    # In LIVE mode, missing `entries` MUST NEVER fall back to mock-shape `error_count_5m`!
    if is_live:
        return False
    err_5m = log_ev.get("error_count_5m")
    return err_5m is not None and int(err_5m) > 0


def evaluate_evidence_sufficiency(
    fault_type: str,
    evidence: dict[str, Any],
    *,
    execution_mode: str | None = None,
    service_name: str | None = None,
) -> EvidenceSufficiencyVerdict:
    """Deterministic Evidence Sufficiency Gate independent of LLM self-reported confidence."""
    mode = resolve_execution_mode(evidence, execution_mode)
    if mode == "mock":
        return EvidenceSufficiencyVerdict(
            sufficient=True,
            available_sources=["mock_fixture"],
            independent_supporting_sources=2,
            reason="MOCK 演示/离线评测模式（不构成真实生产处置依据）。",
        )

    clean_ev = sanitize_evidence_for_live(evidence)
    log_ev = clean_ev.get("log_diagnostics") if isinstance(clean_ev.get("log_diagnostics"), dict) else {}
    db_ev = clean_ev.get("db_diagnostics") if isinstance(clean_ev.get("db_diagnostics"), dict) else {}

    avail: list[str] = []
    unavail: list[str] = []
    log_ok = bool(
        log_ev
        and log_ev.get("probe_available") is not False
        and log_ev.get("log_source_available") is not False
        and log_ev.get("execution_status") not in {"EVIDENCE_UNAVAILABLE", "FAILED"}
    )
    db_ok = bool(
        db_ev
        and db_ev.get("probe_available") is not False
        and db_ev.get("execution_status") not in {"EVIDENCE_UNAVAILABLE", "FAILED"}
    )
    (avail if log_ok else unavail).append("log_diagnostics")
    (avail if db_ok else unavail).append("db_diagnostics")

    if not avail:
        return EvidenceSufficiencyVerdict(
            sufficient=False,
            available_sources=[],
            unavailable_sources=unavail,
            independent_supporting_sources=0,
            reason="所有实测遥测源均不可用（UNAVAILABLE），证据不足。",
        )

    if fault_type == "db_connection_pool_exhausted":
        explicit_pool_log = _has_explicit_pool_exhaustion_log(log_ev)
        total_conn = db_ev.get("total_connections") if db_ok else None
        max_conn = db_ev.get("max_connections") if db_ok else None
        idle_cnt = int(db_ev.get("idle_in_transaction_count") or 0) if db_ok else 0
        cand_targets = (
            db_ev.get("candidate_targets")
            if (db_ok and isinstance(db_ev.get("candidate_targets"), list))
            else []
        )
        util = (
            (float(total_conn) / float(max_conn))
            if (total_conn is not None and max_conn not in (None, 0))
            else None
        )
        has_idle_or_targets = idle_cnt > 0 or len(cand_targets) > 0
        supporting = int(explicit_pool_log) + int(db_ok and has_idle_or_targets)

        if explicit_pool_log and db_ok and (has_idle_or_targets or (util is not None and util >= 0.80)):
            return EvidenceSufficiencyVerdict(
                sufficient=True,
                available_sources=avail,
                unavailable_sources=unavail,
                independent_supporting_sources=max(2, supporting),
                reason="明确连接池耗尽日志与数据库空闲事务/高占用实测相互印证。",
            )
        return EvidenceSufficiencyVerdict(
            sufficient=False,
            available_sources=avail,
            unavailable_sources=unavail,
            independent_supporting_sources=supporting,
            reason=(
                "连接池耗尽证据不足：PG max_connections 容量占比不能直接等同于应用连接池耗尽，"
                "且普通 504/健康或否定描述日志不能确认连接池耗尽；需明确的连接池获取超时日志与数据库实测印证。"
            ),
        )

    if fault_type == "slow_sql_lock_contention":
        waiting_locks = int(db_ev.get("waiting_locks") or 0) if db_ok else 0
        blocking_pids = (
            db_ev.get("blocking_pids")
            if (db_ok and isinstance(db_ev.get("blocking_pids"), list))
            else []
        )
        if db_ok and waiting_locks > 0 and len(blocking_pids) > 0:
            return EvidenceSufficiencyVerdict(
                sufficient=True,
                available_sources=avail,
                unavailable_sources=unavail,
                independent_supporting_sources=1,
                reason=f"pg_locks 直接观测到同库阻塞链（waiting_locks={waiting_locks}, blocking_pids={blocking_pids}）。",
            )
        return EvidenceSufficiencyVerdict(
            sufficient=False,
            available_sources=avail,
            unavailable_sources=unavail,
            independent_supporting_sources=0,
            reason=(
                f"锁争用证据不足：waiting_locks={waiting_locks}, blocking_pids={blocking_pids}，"
                "未观测到可归因的本库阻塞方。"
            ),
        )

    if fault_type == "redis_cache_stampede":
        dual_end_ok, verified_instance_id = (
            _validate_redis_dual_end_identity(db_ev) if db_ok else (False, None)
        )
        window_valid = db_ev.get("window_valid") is True if db_ok else False
        counter_reset = db_ev.get("counter_reset_detected") is True if db_ok else False
        instance_id = verified_instance_id
        window_start = db_ev.get("window_start") if db_ok else None
        window_end = db_ev.get("window_end") if db_ok else None
        win_hits = db_ev.get("window_hits_delta") if db_ok else None
        win_misses = db_ev.get("window_misses_delta") if db_ok else None
        win_miss_rate = db_ev.get("window_miss_rate") if db_ok else None

        has_window_identity = bool(dual_end_ok and verified_instance_id)
        has_sufficient_samples = (
            win_misses is not None
            and int(win_misses) >= MIN_REDIS_STAMPEDE_MISS_SAMPLES
            and (win_hits is None or int(win_hits) >= 0)
        )
        has_stampede_metric = bool(
            db_ok
            and has_window_identity
            and win_miss_rate is not None
            and float(win_miss_rate) >= 0.50
            and has_sufficient_samples
        )
        log_window_complete_ok = (
            log_ok
            and log_ev.get("truncated") is not True
            and log_ev.get("window_complete") is not False
        )
        db_round_id = db_ev.get("sampling_round_id") if db_ok else None
        log_round_id = log_ev.get("redis_sampling_round_id") if log_ok else None
        sampling_round_aligned = not (
            db_round_id and log_round_id and str(db_round_id) != str(log_round_id)
        )
        log_window_covers_redis = True
        if log_ok and (log_ev.get("query_window_start") or log_ev.get("query_window_end")):
            q_start_dt = _parse_aware_utc(log_ev.get("query_window_start"))
            q_end_dt = _parse_aware_utc(log_ev.get("query_window_end"))
            w_start_dt_cmp = _parse_aware_utc(window_start)
            w_end_dt_cmp = _parse_aware_utc(window_end)
            if (
                q_start_dt is None
                or q_end_dt is None
                or w_start_dt_cmp is None
                or w_end_dt_cmp is None
                or q_start_dt > w_start_dt_cmp
                or q_end_dt < w_end_dt_cmp
            ):
                log_window_covers_redis = False

        matched_logs = (
            _extract_corroborating_redis_logs(
                log_ev,
                window_start=str(window_start) if window_start else None,
                window_end=str(window_end) if window_end else None,
                service_name=service_name,
            )
            if (log_window_complete_ok and sampling_round_aligned and log_window_covers_redis)
            else []
        )
        has_corroborating_log = len(matched_logs) > 0
        if has_stampede_metric and has_corroborating_log:
            return EvidenceSufficiencyVerdict(
                sufficient=True,
                available_sources=avail,
                unavailable_sources=unavail,
                independent_supporting_sources=2,
                reason=(
                    f"Redis 实例 {instance_id} 同窗口 [{window_start}..{window_end}] "
                    f"增量未命中率 {win_miss_rate}（misses_delta={win_misses}, hits_delta={win_hits}）"
                    f"与服务 {service_name} 的 {len(matched_logs)} 条同窗口缓存/回源异常日志相互印证。"
                ),
            )
        return EvidenceSufficiencyVerdict(
            sufficient=False,
            available_sources=avail,
            unavailable_sources=unavail,
            independent_supporting_sources=int(has_stampede_metric),
            reason=(
                f"缓存击穿同窗口同服务证据不足：service={service_name}, instance={instance_id}, "
                f"dual_end_ok={dual_end_ok}, window_valid={window_valid}, "
                f"counter_reset={counter_reset}, window_miss_rate={win_miss_rate}, "
                f"window_misses_delta={win_misses}, correlated_logs={len(matched_logs)} "
                f"（需双端验证 Redis 实例身份、严格落入采样窗口且匹配当前业务服务的缓存/回源异常日志）。"
            ),
        )

    return EvidenceSufficiencyVerdict(
        sufficient=False,
        available_sources=avail,
        unavailable_sources=unavail,
        independent_supporting_sources=0,
        reason=(
            f"故障类型 `{fault_type}` 暂未开放 LIVE 自动根因确认（缺少专属证据充分性规则），"
            "默认转入 NEEDS_HUMAN_REVIEW。"
        ),
    )


class ConsensusReport(BaseModel):
    """Structured output produced by the Consensus Arbiter."""

    status: Literal["CONSENSUS_REACHED", "CONFLICT_FAIL_CLOSED"]
    agreed_root_cause: str | None
    top_candidate_root_cause: str
    consensus_confidence: float
    agreement_ratio: float
    disagreement_score: float
    confidence_threshold: float
    max_disagreement: float
    reason: str
    label_scores: dict[str, float]
    hypotheses: list[DiagnosticHypothesis]
    valid_voter_count: int = 0
    unavailable_agents: list[str] = Field(default_factory=list)
    non_confirmable_agents: list[str] = Field(default_factory=list)
    taxonomy_version: str = TAXONOMY_VERSION
    evidence_sufficient: bool = True
    evidence_sufficiency_reason: str = ""

    def to_json_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class ConsensusArbiter:
    """Weighted consensus aggregator with Fail-Closed conflict detection."""

    def __init__(
        self,
        *,
        confidence_threshold: float = DEFAULT_CONFIDENCE_THRESHOLD,
        max_disagreement: float = DEFAULT_MAX_DISAGREEMENT,
    ) -> None:
        self.confidence_threshold = confidence_threshold
        self.max_disagreement = max_disagreement

    def arbitrate(
        self,
        hypotheses: Sequence[DiagnosticHypothesis],
        *,
        evidence_verdict: EvidenceSufficiencyVerdict | None = None,
    ) -> ConsensusReport:
        items = list(hypotheses)
        if not items:
            return ConsensusReport(
                status="CONFLICT_FAIL_CLOSED",
                agreed_root_cause=None,
                top_candidate_root_cause="unknown",
                consensus_confidence=0.0,
                agreement_ratio=0.0,
                disagreement_score=1.0,
                confidence_threshold=self.confidence_threshold,
                max_disagreement=self.max_disagreement,
                reason="未收到任何诊断 Agent 的有效假设，触发 Fail-Closed 挂起等待人工研判。",
                label_scores={},
                hypotheses=[],
            )

        controlled_faults = get_controlled_fault_types()
        normalized_items: list[DiagnosticHypothesis] = []
        norm_by_idx: list[Any] = []
        for hyp in items:
            norm = normalize_root_cause_label(hyp.raw_root_cause_label or hyp.root_cause_label)
            normalized_items.append(
                hyp.model_copy(
                    update={
                        "raw_root_cause_label": norm.raw_label,
                        "canonical_root_cause_label": norm.canonical_label,
                        "normalization_reason": norm.normalization_reason,
                        "label_category": norm.label_category,
                        "is_confirmable_fault": norm.is_confirmable_fault,
                    }
                )
            )
            norm_by_idx.append(norm)

        voting_pairs = [
            (hyp, norm)
            for hyp, norm in zip(normalized_items, norm_by_idx, strict=True)
            if float(hyp.weight) > 0.0 and str(hyp.evidence_source).upper() != "UNAVAILABLE"
        ]
        voting_items = [pair[0] for pair in voting_pairs]
        unavailable_agents = [
            hyp.agent_id
            for hyp in normalized_items
            if not (float(hyp.weight) > 0.0 and str(hyp.evidence_source).upper() != "UNAVAILABLE")
        ]
        if not voting_items:
            return ConsensusReport(
                status="CONFLICT_FAIL_CLOSED",
                agreed_root_cause=None,
                top_candidate_root_cause="evidence_unavailable",
                consensus_confidence=0.0,
                agreement_ratio=0.0,
                disagreement_score=1.0,
                confidence_threshold=self.confidence_threshold,
                max_disagreement=self.max_disagreement,
                reason=(
                    f"所有诊断遥测源均 UNAVAILABLE（{', '.join(unavailable_agents)}），"
                    "缺乏可验证事实证据，触发 Fail-Closed 挂起等待人工研判。"
                ),
                label_scores={},
                hypotheses=normalized_items,
                valid_voter_count=0,
                unavailable_agents=unavailable_agents,
                non_confirmable_agents=[],
                evidence_sufficient=False,
                evidence_sufficiency_reason=(
                    evidence_verdict.reason if evidence_verdict is not None else "所有遥测源均不可用。"
                ),
            )

        # Executable Fault Allowlist (DR-B1 / DR-B2):
        # Only canonical, confirmable fault types may contribute positive voting mass.
        # Non-confirmable labels (control, healthy, negated, ambiguous, unknown) STILL
        # count in total_weight / total_mass so they can never inflate confidence.
        label_scores: dict[str, float] = {}
        non_confirmable_scores: dict[str, float] = {}
        non_confirmable_agents: list[str] = []
        total_weight = 0.0
        total_mass = 0.0
        for hyp, norm in voting_pairs:
            w = float(hyp.weight)
            weighted_conf = w * float(hyp.confidence)
            total_weight += w
            total_mass += weighted_conf
            if norm.is_confirmable_fault and norm.canonical_label in controlled_faults:
                label_scores[norm.canonical_label] = (
                    label_scores.get(norm.canonical_label, 0.0) + weighted_conf
                )
            else:
                non_confirmable_agents.append(hyp.agent_id)
                non_confirmable_scores[norm.canonical_label] = (
                    non_confirmable_scores.get(norm.canonical_label, 0.0) + weighted_conf
                )

        if label_scores:
            top_label = max(label_scores.items(), key=lambda kv: (kv[1], kv[0]))[0]
            top_score = label_scores[top_label]
            top_is_confirmable = top_label in controlled_faults
        else:
            top_label = (
                max(non_confirmable_scores.items(), key=lambda kv: (kv[1], kv[0]))[0]
                if non_confirmable_scores
                else "unknown_fault"
            )
            top_score = 0.0
            top_is_confirmable = False

        agreement_ratio = (top_score / total_mass) if total_mass > 0.0 else 0.0
        disagreement_score = max(0.0, 1.0 - agreement_ratio)
        consensus_confidence = (top_score / total_weight) if total_weight > 0.0 else 0.0

        rounded_scores = {k: round(v, 4) for k, v in label_scores.items()}

        has_conflict = disagreement_score > self.max_disagreement
        below_threshold = consensus_confidence < self.confidence_threshold
        # Single remaining voter cannot self-confirm with weak/partial confidence;
        # only strong direct primary-domain evidence (>= 0.85, e.g. real PG row-lock blocking
        # or >= 80% pool saturation) may proceed when other telemetry sources are UNAVAILABLE.
        insufficient_quorum = (
            len(normalized_items) >= 2 and len(voting_items) < 2 and consensus_confidence < 0.85
        )
        non_confirmable_top = not top_is_confirmable
        insufficient_evidence = (
            non_confirmable_top
            or top_label in {"insufficient_evidence", "evidence_unavailable"}
            or (evidence_verdict is not None and not evidence_verdict.sufficient)
        )
        ev_sufficient_flag = (
            False
            if (
                top_label in {"insufficient_evidence", "evidence_unavailable"}
                or (evidence_verdict is not None and not evidence_verdict.sufficient)
            )
            else not non_confirmable_top
        )
        ev_reason = evidence_verdict.reason if evidence_verdict is not None else ""
        unavail_suffix = (
            f"（有效投票智能体 {len(voting_items)}/{len(normalized_items)}，不可用数据源：{', '.join(unavailable_agents)} 已标记 UNAVAILABLE 且未参与正向投票）"
            if unavailable_agents
            else ""
        )

        if has_conflict or below_threshold or insufficient_quorum or insufficient_evidence:
            reasons: list[str] = []
            if non_confirmable_top:
                reasons.append(
                    f"最高候选标签 `{top_label}` 不在受控可确认故障白名单内（控制/健康/否定/歧义/未知标签禁止达成自动共识）"
                )
            if has_conflict:
                reasons.append(
                    f"多智能体诊断意见存在严重分歧（分歧度 {disagreement_score:.2f} > 阈值 {self.max_disagreement:.2f}）"
                )
            if insufficient_quorum:
                reasons.append(
                    f"有效投票智能体不足（仅 {len(voting_items)}/{len(normalized_items)} 个），单一数据源无法形成多智能体共识"
                )
            if insufficient_evidence and not non_confirmable_top:
                reasons.append(ev_reason or "现有实测证据不足以确认根因（insufficient_evidence）")
            if below_threshold:
                reasons.append(
                    f"最高候选根因 `{top_label}` 加权共识置信度不足（{consensus_confidence:.2f} < 阈值 {self.confidence_threshold:.2f}）"
                )
            return ConsensusReport(
                status="CONFLICT_FAIL_CLOSED",
                agreed_root_cause=None,
                top_candidate_root_cause=top_label,
                consensus_confidence=round(consensus_confidence, 4),
                agreement_ratio=round(agreement_ratio, 4),
                disagreement_score=round(disagreement_score, 4),
                confidence_threshold=self.confidence_threshold,
                max_disagreement=self.max_disagreement,
                reason="；".join(reasons) + f"。{unavail_suffix}已触发 Fail-Closed 挂起等待人工研判，严禁盲目生成高危修复。",
                label_scores=rounded_scores,
                hypotheses=normalized_items,
                valid_voter_count=len(voting_items),
                unavailable_agents=unavailable_agents,
                non_confirmable_agents=non_confirmable_agents,
                evidence_sufficient=ev_sufficient_flag,
                evidence_sufficiency_reason=ev_reason,
            )

        return ConsensusReport(
            status="CONSENSUS_REACHED",
            agreed_root_cause=top_label,
            top_candidate_root_cause=top_label,
            consensus_confidence=round(consensus_confidence, 4),
            agreement_ratio=round(agreement_ratio, 4),
            disagreement_score=round(disagreement_score, 4),
            confidence_threshold=self.confidence_threshold,
            max_disagreement=self.max_disagreement,
            reason=(
                f"多智能体达成共识：确认根因为 `{top_label}`"
                f"（加权共识置信度 {consensus_confidence:.2f}，一致率 {agreement_ratio * 100:.1f}%）。{unavail_suffix}"
            ),
            label_scores=rounded_scores,
            hypotheses=normalized_items,
            valid_voter_count=len(voting_items),
            unavailable_agents=unavailable_agents,
            non_confirmable_agents=non_confirmable_agents,
            evidence_sufficient=True,
            evidence_sufficiency_reason=ev_reason,
        )


_IGNORED_EVIDENCE_KEYS = {
    "mode",
    "evidence_source",
    "source",
    "service",
    "peer_url",
    "target_skill",
    "a2a_status",
    "task_id",
    "artifacts",
    "note",
    "log_source_available",
}


def _extract_agent_citations(
    agent_id: str, evidence: dict[str, Any]
) -> tuple[list[EvidenceCitation], str]:
    """Mine concrete metric/log citations from blackboard evidence to ground each specialist."""
    citations: list[EvidenceCitation] = []
    sources_seen: set[str] = set()
    seen_metrics: set[str] = set()

    def _add(metric: str, val: Any, tool: str, src: str) -> None:
        if metric in seen_metrics or val is None or val == "" or val == []:
            return
        if isinstance(val, dict):
            formatted = ", ".join(f"{k}={v}" for k, v in list(val.items())[:3])
        elif isinstance(val, list):
            formatted = ", ".join(str(x) for x in val[:2])
        else:
            formatted = str(val)
        if not formatted:
            return
        if len(formatted) > 120:
            formatted = formatted[:117] + "..."
        seen_metrics.add(metric)
        citations.append(
            EvidenceCitation(
                metric=metric,
                value=formatted,
                source_tool=tool,
                evidence_source=src,
            )
        )
        sources_seen.add(src)

    def _mine_dict(d: dict[str, Any], tool: str, src: str, preferred: tuple[str, ...]) -> None:
        for k in preferred:
            if k in d and k not in _IGNORED_EVIDENCE_KEYS:
                _add(k, d[k], tool, src)
        for k, v in d.items():
            if len(citations) >= 4:
                break
            if k not in _IGNORED_EVIDENCE_KEYS and not k.startswith("_"):
                _add(k, v, tool, src)

    db_ev = evidence.get("db_diagnostics") if isinstance(evidence.get("db_diagnostics"), dict) else {}
    log_ev = evidence.get("log_diagnostics") if isinstance(evidence.get("log_diagnostics"), dict) else {}
    a2a_ev = evidence.get("a2a_diagnosis") if isinstance(evidence.get("a2a_diagnosis"), dict) else {}

    if agent_id == "DB_AGENT":
        if a2a_ev:
            src = str(a2a_ev.get("evidence_source", "MOCK"))
            tool = str(a2a_ev.get("target_skill") or "delegate_a2a_diagnosis")
            artifacts = a2a_ev.get("artifacts") if isinstance(a2a_ev.get("artifacts"), dict) else {}
            _mine_dict(
                artifacts,
                tool,
                src,
                (
                    "slow_cypher_count_5m",
                    "connection_pool_usage",
                    "active_transactions",
                    "missing_indexes",
                    "rag_p99_ms",
                    "empty_recall_rate",
                    "vector_index_ef_search",
                ),
            )
        if db_ev:
            src = str(db_ev.get("evidence_source", "MOCK"))
            tool = str(db_ev.get("source") or "db_diagnostics")
            _mine_dict(
                db_ev,
                tool,
                src,
                (
                    "active_connections",
                    "total_connections",
                    "max_connections",
                    "idle_in_transaction_count",
                    "waiting_locks",
                    "total_locks",
                    "oldest_idle_tx_seconds",
                ),
            )
    elif agent_id == "CACHE_AGENT":
        if db_ev and any(
            k in db_ev
            for k in (
                "cache_hit_ratio",
                "used_memory_human",
                "used_memory_mb",
                "evicted_keys",
                "keyspace_misses",
                "miss_rate",
                "hotkey_qps",
                "top_hotkeys",
            )
        ):
            src = str(db_ev.get("evidence_source", "MOCK"))
            tool = str(db_ev.get("source") or "redis_diagnostics")
            _mine_dict(
                db_ev,
                tool,
                src,
                (
                    "redis_instance_id",
                    "window_miss_rate",
                    "window_misses_delta",
                    "window_hits_delta",
                    "window_start",
                    "window_end",
                    "miss_rate",
                    "cache_hit_ratio",
                    "used_memory_human",
                    "evicted_keys",
                    "keyspace_misses",
                    "instantaneous_ops_per_sec",
                    "top_hotkeys",
                ),
            )
        if not citations:
            is_live_context = (
                str(db_ev.get("evidence_source", "")).upper() == "LIVE"
                or str(log_ev.get("evidence_source", "")).upper() == "LIVE"
                or str(db_ev.get("mode", "")).lower() == "live"
                or str(log_ev.get("mode", "")).lower() == "live"
            )
            if is_live_context:
                _add(
                    "cache_telemetry",
                    "UNAVAILABLE（未采集到 Redis 命中率/延迟遥测数据，不得推断缓存正常）",
                    "cache_cross_check",
                    "UNAVAILABLE",
                )
                return citations[:4], "UNAVAILABLE"
            src = str(db_ev.get("evidence_source") or a2a_ev.get("evidence_source") or "MOCK")
            _add("cache_status", "模拟交叉校验：未触发缓存击穿预设规则", "cache_cross_check", src)
    elif agent_id == "LOG_AGENT":
        if log_ev:
            src = str(log_ev.get("evidence_source", "MOCK"))
            tool = str(log_ev.get("source") or "log_diagnostics")
            if log_ev.get("log_source_available") is False or log_ev.get("probe_available") is False:
                _add(
                    "log_source_available",
                    "UNAVAILABLE（日志遥测源不可达，无真实日志证据）",
                    tool,
                    "UNAVAILABLE",
                )
                return citations[:4], "UNAVAILABLE"
            else:
                _mine_dict(
                    log_ev,
                    tool,
                    src,
                    (
                        "error_count_5m",
                        "error_count",
                        "slow_query_count_5m",
                        "p99_latency_ms",
                        "top_signature",
                        "sample_lines",
                        "entries",
                    ),
                )

    if agent_id == "DB_AGENT" and db_ev.get("probe_available") is False:
        return citations[:4], "UNAVAILABLE"

    resolved_source = (
        "LIVE"
        if (sources_seen and sources_seen == {"LIVE"})
        else (next(iter(sources_seen)) if sources_seen else "MOCK")
    )
    return citations[:4], resolved_source


async def run_parallel_diagnosis_and_attribution(
    *,
    llm_provider: LLMProvider,
    fault_type: str,
    service_name: str,
    evidence: dict[str, Any],
    alert_payload: dict[str, Any],
    skill: RunbookSkill,
    arbiter: ConsensusArbiter | None = None,
    execution_mode: str | None = None,
) -> tuple[ConsensusReport, ShapleyAttributionReport]:
    """Dispatch DB_AGENT, CACHE_AGENT, LOG_AGENT in parallel, arbitrate consensus, and compute exact Shapley."""
    mode = resolve_execution_mode(evidence, execution_mode)
    effective_evidence = sanitize_evidence_for_live(evidence) if mode == "live" else evidence

    hypotheses = list(
        await asyncio.gather(
            *(
                llm_provider.diagnose_specialist_hypothesis(
                    agent_id=agent_id,
                    fault_type=fault_type,
                    service_name=service_name,
                    evidence=effective_evidence,
                    alert_payload=alert_payload,
                    skill=skill,
                )
                for agent_id in SPECIALIST_AGENT_ROLES
            )
        )
    )
    for hyp in hypotheses:
        citations, ev_src = _extract_agent_citations(hyp.agent_id, effective_evidence)
        if citations and not hyp.evidence_citations:
            hyp.evidence_citations = citations
        if mode == "live":
            # In LIVE mode, ONLY explicitly LIVE evidence may cast a vote or receive Shapley credit.
            if (
                str(hyp.evidence_source).upper() == "UNAVAILABLE"
                or str(ev_src).upper() != "LIVE"
            ):
                hyp.evidence_source = "UNAVAILABLE"
                hyp.weight = 0.0
                hyp.confidence = 0.0
            else:
                hyp.evidence_source = "LIVE"
        else:
            if str(hyp.evidence_source).upper() == "UNAVAILABLE" or str(ev_src).upper() == "UNAVAILABLE":
                hyp.evidence_source = "UNAVAILABLE"
                hyp.weight = 0.0
                hyp.confidence = 0.0
            else:
                hyp.evidence_source = ev_src

    active_arbiter = arbiter or ConsensusArbiter()
    evidence_verdict = evaluate_evidence_sufficiency(
        fault_type,
        effective_evidence,
        execution_mode=mode,
        service_name=service_name,
    )
    consensus = active_arbiter.arbitrate(hypotheses, evidence_verdict=evidence_verdict)
    target_label = consensus.agreed_root_cause or consensus.top_candidate_root_cause
    shapley = compute_exact_shapley(hypotheses, target_root_cause=target_label)
    return consensus, shapley
