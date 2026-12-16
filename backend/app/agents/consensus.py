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
from app.skills.loader import RunbookSkill

SPECIALIST_AGENT_ROLES: tuple[str, ...] = ("DB_AGENT", "CACHE_AGENT", "LOG_AGENT")

DEFAULT_CONFIDENCE_THRESHOLD = 0.60
DEFAULT_MAX_DISAGREEMENT = 0.40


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

    def arbitrate(self, hypotheses: Sequence[DiagnosticHypothesis]) -> ConsensusReport:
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

        voting_items = [
            hyp
            for hyp in items
            if float(hyp.weight) > 0.0 and str(hyp.evidence_source).upper() != "UNAVAILABLE"
        ]
        unavailable_agents = [hyp.agent_id for hyp in items if hyp not in voting_items]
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
                hypotheses=items,
                valid_voter_count=0,
                unavailable_agents=unavailable_agents,
            )

        label_scores: dict[str, float] = {}
        total_weight = 0.0
        for hyp in voting_items:
            weighted_conf = float(hyp.weight) * float(hyp.confidence)
            label_scores[hyp.root_cause_label] = (
                label_scores.get(hyp.root_cause_label, 0.0) + weighted_conf
            )
            total_weight += float(hyp.weight)

        total_mass = sum(label_scores.values())
        top_label = max(label_scores.items(), key=lambda kv: (kv[1], kv[0]))[0]
        top_score = label_scores[top_label]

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
            len(items) >= 2 and len(voting_items) < 2 and consensus_confidence < 0.85
        )
        insufficient_evidence = top_label in {"insufficient_evidence", "evidence_unavailable"}
        unavail_suffix = (
            f"（有效投票智能体 {len(voting_items)}/{len(items)}，不可用数据源：{', '.join(unavailable_agents)} 已标记 UNAVAILABLE 且未参与正向投票）"
            if unavailable_agents
            else ""
        )

        if has_conflict or below_threshold or insufficient_quorum or insufficient_evidence:
            reasons: list[str] = []
            if has_conflict:
                reasons.append(
                    f"多智能体诊断意见存在严重分歧（分歧度 {disagreement_score:.2f} > 阈值 {self.max_disagreement:.2f}）"
                )
            if insufficient_quorum:
                reasons.append(
                    f"有效投票智能体不足（仅 {len(voting_items)}/{len(items)} 个），单一数据源无法形成多智能体共识"
                )
            if insufficient_evidence:
                reasons.append("现有实测证据不足以确认根因（insufficient_evidence）")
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
                hypotheses=items,
                valid_voter_count=len(voting_items),
                unavailable_agents=unavailable_agents,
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
            hypotheses=items,
            valid_voter_count=len(voting_items),
            unavailable_agents=unavailable_agents,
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
) -> tuple[ConsensusReport, ShapleyAttributionReport]:
    """Dispatch DB_AGENT, CACHE_AGENT, LOG_AGENT in parallel, arbitrate consensus, and compute exact Shapley."""
    hypotheses = list(
        await asyncio.gather(
            *(
                llm_provider.diagnose_specialist_hypothesis(
                    agent_id=agent_id,
                    fault_type=fault_type,
                    service_name=service_name,
                    evidence=evidence,
                    alert_payload=alert_payload,
                    skill=skill,
                )
                for agent_id in SPECIALIST_AGENT_ROLES
            )
        )
    )
    for hyp in hypotheses:
        citations, ev_src = _extract_agent_citations(hyp.agent_id, evidence)
        if citations and not hyp.evidence_citations:
            hyp.evidence_citations = citations
        if str(hyp.evidence_source).upper() == "UNAVAILABLE" or str(ev_src).upper() == "UNAVAILABLE":
            hyp.evidence_source = "UNAVAILABLE"
            hyp.weight = 0.0
            hyp.confidence = 0.0
        else:
            hyp.evidence_source = ev_src

    active_arbiter = arbiter or ConsensusArbiter()
    consensus = active_arbiter.arbitrate(hypotheses)
    target_label = consensus.agreed_root_cause or consensus.top_candidate_root_cause
    shapley = compute_exact_shapley(hypotheses, target_root_cause=target_label)
    return consensus, shapley
