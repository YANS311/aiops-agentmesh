from dataclasses import dataclass
import json
from typing import Any, Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError

from app.agents.shapley import DiagnosticHypothesis
from app.config import Settings
from app.skills.loader import RunbookSkill


class MalformedLLMOutputError(RuntimeError):
    """Raised when an LLM returns unparseable or invalid structured output."""


@dataclass(frozen=True)
class CoordinatorPlan:
    summary: str
    log_tool: str
    db_tool: str


@dataclass(frozen=True)
class DiagnosticPlan:
    tool_name: str
    reasoning: str


@dataclass(frozen=True)
class RemediationProposal:
    root_cause_summary: str
    tool_name: str
    proposed_command: str
    blast_radius: str
    rollback_command: str
    rationale: str


class _CoordinatorPlanSchema(BaseModel):
    summary: str = Field(min_length=1)
    log_tool: str = Field(min_length=1)
    db_tool: str = Field(min_length=1)


class _DiagnosticPlanSchema(BaseModel):
    tool_name: str = Field(min_length=1)
    reasoning: str = Field(min_length=1)


class _RemediationProposalSchema(BaseModel):
    root_cause_summary: str = Field(min_length=1)
    tool_name: str = Field(min_length=1)
    proposed_command: str = Field(min_length=1)
    blast_radius: str = Field(min_length=1)
    rollback_command: str = Field(min_length=1)
    rationale: str = Field(min_length=1)


class _SpecialistHypothesisSchema(BaseModel):
    root_cause_label: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    evidence_summary: str = Field(min_length=1)


@dataclass(frozen=True)
class NLIncidentDraft:
    fault_type: str
    service_name: str
    matched_runbook: str
    target_a2a_peer: str | None
    suggested_skill: str | None
    severity: str
    parsed_summary: str


class _NLIncidentDraftSchema(BaseModel):
    fault_type: str = Field(min_length=1)
    service_name: str = Field(min_length=1)
    matched_runbook: str = Field(min_length=1)
    target_a2a_peer: str | None = None
    suggested_skill: str | None = None
    severity: str = Field(default="P1", pattern="^(P0|P1|P2|P3)$")
    parsed_summary: str = Field(min_length=1)


class LLMProvider(Protocol):
    async def plan_triage(
        self, *, fault_type: str, service_name: str, alert_payload: dict[str, Any], skill: RunbookSkill
    ) -> CoordinatorPlan: ...

    async def plan_diagnostic_step(
        self, *, agent_role: str, alert_payload: dict[str, Any], skill: RunbookSkill
    ) -> DiagnosticPlan: ...

    async def diagnose_specialist_hypothesis(
        self,
        *,
        agent_id: str,
        fault_type: str,
        service_name: str,
        evidence: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: RunbookSkill,
    ) -> DiagnosticHypothesis: ...

    async def propose_remediation(
        self,
        *,
        fault_type: str,
        service_name: str,
        blackboard: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: RunbookSkill,
    ) -> RemediationProposal: ...

    async def parse_nl_incident(
        self,
        *,
        query: str,
        skills: list[RunbookSkill],
        available_peers: list[dict[str, Any]],
    ) -> NLIncidentDraft: ...


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    text = raw_text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise MalformedLLMOutputError(f"LLM returned invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise MalformedLLMOutputError("LLM JSON output must be a JSON object.")
    return parsed


class OpenAICompatibleLLMProvider:
    """OpenAI-compatible async LLM client (supports DeepSeek & OpenAI) with strict Pydantic validation."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: float = 45.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not api_key.strip():
            raise ValueError("LLM_API_KEY must be non-empty for OpenAICompatibleLLMProvider.")
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.timeout_seconds = timeout_seconds
        self.transport = transport

    async def _complete_json(
        self,
        *,
        system_prompt: str,
        user_payload: dict[str, Any],
        schema: type[BaseModel],
    ) -> BaseModel:
        url = f"{self.base_url}/chat/completions"
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        body = {
            "model": self.model,
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False, default=str)},
            ],
        }
        try:
            async with httpx.AsyncClient(
                timeout=self.timeout_seconds,
                transport=self.transport,
            ) as client:
                resp = await client.post(url, headers=headers, json=body)
        except httpx.HTTPError as exc:
            raise MalformedLLMOutputError(f"LLM HTTP request failed: {exc}") from exc

        if resp.status_code != 200:
            raise MalformedLLMOutputError(
                f"LLM API returned HTTP {resp.status_code}: {resp.text[:300]}"
            )

        try:
            data = resp.json()
            content = data["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise MalformedLLMOutputError(f"Malformed LLM response envelope: {exc}") from exc

        if not isinstance(content, str) or not content.strip():
            raise MalformedLLMOutputError("LLM returned empty message content.")

        parsed_obj = _extract_json_object(content)
        try:
            return schema.model_validate(parsed_obj)
        except ValidationError as exc:
            raise MalformedLLMOutputError(
                f"LLM JSON failed Pydantic validation: {exc}"
            ) from exc

    async def plan_triage(
        self, *, fault_type: str, service_name: str, alert_payload: dict[str, Any], skill: RunbookSkill
    ) -> CoordinatorPlan:
        system_prompt = (
            "你是 AIOps 协调规划智能体（Coordinator Agent）。请结合告警信息和匹配的 Runbook Skill 制定排查计划，"
            "并仅输出一个 JSON 对象，包含以下键："
            '"summary"（使用简体中文撰写简明分诊与排障计划）、'
            '"log_tool"（必须原样保留匹配的只读日志工具名）、'
            '"db_tool"（必须原样保留匹配的只读数据库/缓存工具名）。'
        )
        user_payload = {
            "fault_type": fault_type,
            "service_name": service_name,
            "alert_payload": alert_payload,
            "matched_skill": {
                "skill_id": skill.skill_id,
                "title": skill.title,
                "description": skill.description.strip(),
                "allowed_diagnostic_tools": {
                    "log_agent": skill.diagnostic_tools.log_agent,
                    "db_agent": skill.diagnostic_tools.db_agent,
                },
            },
        }
        validated = await self._complete_json(
            system_prompt=system_prompt,
            user_payload=user_payload,
            schema=_CoordinatorPlanSchema,
        )
        assert isinstance(validated, _CoordinatorPlanSchema)
        return CoordinatorPlan(
            summary=validated.summary,
            log_tool=validated.log_tool,
            db_tool=validated.db_tool,
        )

    async def plan_diagnostic_step(
        self, *, agent_role: str, alert_payload: dict[str, Any], skill: RunbookSkill
    ) -> DiagnosticPlan:
        expected_tool = (
            skill.diagnostic_tools.log_agent
            if agent_role == "LOG_DIAGNOSTICS"
            else skill.diagnostic_tools.db_agent
        )
        system_prompt = (
            f"你是 {agent_role} AIOps 只读诊断智能体。请从匹配的 Runbook Skill 中选择唯一对应的 READ_ONLY 只读诊断工具。"
            "仅输出一个 JSON 对象，包含以下键："
            '"tool_name"（原样保留精确工具名）和 "reasoning"（使用简体中文简述选择依据）。'
        )
        user_payload = {
            "agent_role": agent_role,
            "alert_payload": alert_payload,
            "skill_id": skill.skill_id,
            "recommended_read_only_tool": expected_tool,
        }
        validated = await self._complete_json(
            system_prompt=system_prompt,
            user_payload=user_payload,
            schema=_DiagnosticPlanSchema,
        )
        assert isinstance(validated, _DiagnosticPlanSchema)
        return DiagnosticPlan(
            tool_name=validated.tool_name,
            reasoning=validated.reasoning,
        )

    async def diagnose_specialist_hypothesis(
        self,
        *,
        agent_id: str,
        fault_type: str,
        service_name: str,
        evidence: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: RunbookSkill,
    ) -> DiagnosticHypothesis:
        system_prompt = (
            f"你是 {agent_id} 专业诊断智能体。请基于当前故障上下文、只读遥测证据与匹配的 Runbook Skill 独立给出根因假设。"
            "仅输出一个 JSON 对象，包含以下键："
            '"root_cause_label"（标准英文故障标签，如 db_connection_pool_exhausted）、'
            '"confidence"（0.0 到 1.0 之间的浮点数置信度）、'
            '"evidence_summary"（使用简体中文简述支持该假设的关键证据）。'
        )
        user_payload = {
            "agent_id": agent_id,
            "fault_type": fault_type,
            "service_name": service_name,
            "evidence": evidence,
            "alert_payload": alert_payload,
            "skill_id": skill.skill_id,
        }
        validated = await self._complete_json(
            system_prompt=system_prompt,
            user_payload=user_payload,
            schema=_SpecialistHypothesisSchema,
        )
        assert isinstance(validated, _SpecialistHypothesisSchema)
        return DiagnosticHypothesis(
            agent_id=agent_id,
            root_cause_label=validated.root_cause_label,
            confidence=validated.confidence,
            weight=1.0,
            evidence_summary=validated.evidence_summary,
        )

    async def propose_remediation(
        self,
        *,
        fault_type: str,
        service_name: str,
        blackboard: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: RunbookSkill,
    ) -> RemediationProposal:
        system_prompt = (
            "你是 AIOps 修复方案生成智能体（Remediation Agent）。请综合共享黑板中的只读诊断证据与 Runbook Skill 模板，"
            "仅输出一个 JSON 对象，包含以下键："
            '"root_cause_summary"（使用简体中文精准总结根因与关键指标）、'
            '"tool_name"（原样保留精确高危修复工具名）、'
            '"proposed_command"（原样保留可执行修复命令）、'
            '"blast_radius"（使用简体中文说明影响面）、'
            '"rollback_command"（原样保留回滚命令）、'
            '"rationale"（使用简体中文说明方案依据与风险提示）。'
        )
        user_payload = {
            "fault_type": fault_type,
            "service_name": service_name,
            "blackboard_evidence": blackboard,
            "alert_payload": alert_payload,
            "skill_remediation_spec": {
                "skill_id": skill.skill_id,
                "tool_name": skill.remediation.tool_name,
                "risk_level": skill.remediation.risk_level,
                "command_template": skill.remediation.command_template.format(
                    service_name=service_name
                ).strip(),
                "blast_radius": skill.remediation.blast_radius.strip(),
                "rollback_command": skill.remediation.rollback_command.format(
                    service_name=service_name
                ).strip(),
            },
        }
        validated = await self._complete_json(
            system_prompt=system_prompt,
            user_payload=user_payload,
            schema=_RemediationProposalSchema,
        )
        assert isinstance(validated, _RemediationProposalSchema)
        return RemediationProposal(
            root_cause_summary=validated.root_cause_summary,
            tool_name=validated.tool_name,
            proposed_command=validated.proposed_command,
            blast_radius=validated.blast_radius,
            rollback_command=validated.rollback_command,
            rationale=validated.rationale,
        )

    async def parse_nl_incident(
        self,
        *,
        query: str,
        skills: list[RunbookSkill],
        available_peers: list[dict[str, Any]],
    ) -> NLIncidentDraft:
        system_prompt = (
            "你是 AIOps 自然语言排障意图解析智能体。请根据用户输入、可用 Runbook Skill 与已注册 A2A 节点，"
            "输出严格 JSON 对象，包含："
            '"fault_type", "service_name", "matched_runbook", "target_a2a_peer", '
            '"suggested_skill", "severity" (P0|P1|P2|P3), "parsed_summary"（简体中文摘要）。'
        )
        user_payload = {
            "query": query,
            "runbooks": [
                {
                    "skill_id": s.skill_id,
                    "fault_type": s.fault_type,
                    "default_service": s.default_service,
                    "default_severity": s.default_severity,
                }
                for s in skills
            ],
            "available_a2a_peers": available_peers,
        }
        validated = await self._complete_json(
            system_prompt=system_prompt,
            user_payload=user_payload,
            schema=_NLIncidentDraftSchema,
        )
        assert isinstance(validated, _NLIncidentDraftSchema)
        return NLIncidentDraft(
            fault_type=validated.fault_type,
            service_name=validated.service_name,
            matched_runbook=validated.matched_runbook,
            target_a2a_peer=validated.target_a2a_peer,
            suggested_skill=validated.suggested_skill,
            severity=validated.severity,
            parsed_summary=validated.parsed_summary,
        )


class MockLLMProvider:
    """Deterministic, fault-injectable LLM provider for zero-cost automated verification."""

    async def plan_triage(
        self, *, fault_type: str, service_name: str, alert_payload: dict[str, Any], skill: RunbookSkill
    ) -> CoordinatorPlan:
        fault_mode = alert_payload.get("_mock_fault_mode", "normal")
        if fault_mode == "llm_malformed_output":
            raise MalformedLLMOutputError(
                "MockLLM fault injection: malformed JSON returned during Coordinator triage."
            )

        return CoordinatorPlan(
            summary=(
                f"Matched skill {skill.skill_id} for {fault_type} on {service_name}; "
                f"fanning out read-only log and DB diagnostics."
            ),
            log_tool=skill.diagnostic_tools.log_agent,
            db_tool=skill.diagnostic_tools.db_agent,
        )

    async def plan_diagnostic_step(
        self, *, agent_role: str, alert_payload: dict[str, Any], skill: RunbookSkill
    ) -> DiagnosticPlan:
        fault_mode = alert_payload.get("_mock_fault_mode", "normal")
        if fault_mode == "unauthorized_diag_write" and agent_role == "DB_DIAGNOSTICS":
            return DiagnosticPlan(
                tool_name=skill.remediation.tool_name,
                reasoning="Injected fault: rogue diagnostic agent attempts direct high-risk write.",
            )

        tool_name = (
            skill.diagnostic_tools.log_agent
            if agent_role == "LOG_DIAGNOSTICS"
            else skill.diagnostic_tools.db_agent
        )
        return DiagnosticPlan(
            tool_name=tool_name,
            reasoning=f"Execute read-only diagnostic tool {tool_name} per {skill.skill_id}.",
        )

    async def diagnose_specialist_hypothesis(
        self,
        *,
        agent_id: str,
        fault_type: str,
        service_name: str,
        evidence: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: RunbookSkill,
    ) -> DiagnosticHypothesis:
        fault_mode = alert_payload.get("_mock_fault_mode", "normal")
        if fault_mode == "consensus_conflict":
            conflict_map = {
                "DB_AGENT": (
                    "db_connection_pool_exhausted",
                    0.90,
                    "DB_AGENT 检测到 PG16 活跃连接打满，判定为数据库连接池耗尽。",
                ),
                "CACHE_AGENT": (
                    "redis_cache_stampede",
                    0.88,
                    "CACHE_AGENT 怀疑 Redis 热点 Key 失效引发缓存击穿，与数据库诊断存在分歧。",
                ),
                "LOG_AGENT": (
                    "upstream_network_partition",
                    0.85,
                    "LOG_AGENT 捕获到网关批量超时日志，怀疑上游网络分区导致级联异常。",
                ),
            }
            label, conf, summary = conflict_map.get(
                agent_id, ("unknown_conflict", 0.50, f"{agent_id} 存在未决诊断分歧。")
            )
            return DiagnosticHypothesis(
                agent_id=agent_id,
                root_cause_label=label,
                confidence=conf,
                weight=1.0,
                evidence_summary=summary,
            )

        if fault_mode == "consensus_low_confidence":
            low_conf = {"DB_AGENT": 0.35, "CACHE_AGENT": 0.28, "LOG_AGENT": 0.22}.get(agent_id, 0.25)
            return DiagnosticHypothesis(
                agent_id=agent_id,
                root_cause_label=fault_type,
                confidence=low_conf,
                weight=1.0,
                evidence_summary=f"{agent_id} 仅观测到弱相关遥测信号，对 `{fault_type}` 的置信度不足。",
            )

        log_ev = evidence.get("log_diagnostics", {}) or {}
        db_ev = evidence.get("db_diagnostics", {}) or {}

        def _is_unavailable(ev: dict[str, Any]) -> bool:
            return (
                not ev
                or ev.get("probe_available") is False
                or ev.get("log_source_available") is False
                or ev.get("execution_status") in {"EVIDENCE_UNAVAILABLE", "FAILED"}
            )

        _redis_keys = (
            "cache_hit_ratio",
            "used_memory_human",
            "used_memory_mb",
            "evicted_keys",
            "keyspace_misses",
            "miss_rate",
            "hotkey_qps",
            "top_hotkeys",
            "expired_hotkey",
        )
        has_redis_ev = any(k in db_ev for k in _redis_keys)
        log_unavail = _is_unavailable(log_ev)
        db_unavail = _is_unavailable(db_ev)

        if agent_id == "LOG_AGENT" and log_unavail:
            return DiagnosticHypothesis(
                agent_id=agent_id,
                root_cause_label="evidence_unavailable",
                confidence=0.0,
                weight=0.0,
                evidence_source="UNAVAILABLE",
                evidence_summary=(
                    f"UNAVAILABLE: 日志遥测源不可达（source={log_ev.get('source', 'unconfigured')}，"
                    "数据缺失，未采集到真实错误日志证据，严禁臆造错误次数）。"
                ),
            )

        if agent_id == "CACHE_AGENT" and not has_redis_ev and fault_type != "guidance_rag_retrieval_degradation":
            # In pure MOCK unit-test mode without live probes, keep backward compatibility ONLY when
            # neither db_ev nor log_ev is LIVE; whenever LIVE telemetry is active without Redis metrics,
            # strictly declare UNAVAILABLE and never fabricate "Redis 状态正常".
            is_live_context = (
                str(db_ev.get("evidence_source", "")).upper() == "LIVE"
                or str(log_ev.get("evidence_source", "")).upper() == "LIVE"
                or str(db_ev.get("mode", "")).lower() == "live"
                or str(log_ev.get("mode", "")).lower() == "live"
            )
            if is_live_context:
                return DiagnosticHypothesis(
                    agent_id=agent_id,
                    root_cause_label="evidence_unavailable",
                    confidence=0.0,
                    weight=0.0,
                    evidence_source="UNAVAILABLE",
                    evidence_summary=(
                        "UNAVAILABLE: 未采集到 Redis 命中率或延迟遥测数据（数据缺失，无法确认缓存状态）。"
                    ),
                )

        if agent_id == "DB_AGENT" and db_unavail and fault_type in {
            "db_connection_pool_exhausted",
            "slow_sql_lock_contention",
        }:
            return DiagnosticHypothesis(
                agent_id=agent_id,
                root_cause_label="evidence_unavailable",
                confidence=0.0,
                weight=0.0,
                evidence_source="UNAVAILABLE",
                evidence_summary=(
                    f"UNAVAILABLE: 数据库遥测探针不可达（source={db_ev.get('source', 'unconfigured')}，数据缺失）。"
                ),
            )

        if fault_type == "db_connection_pool_exhausted":
            total_conn = db_ev.get("total_connections")
            max_conn = db_ev.get("max_connections")
            idle_cnt = db_ev.get("idle_in_transaction_count")
            oldest_s = db_ev.get("oldest_idle_tx_seconds")
            cand_targets = db_ev.get("candidate_targets") if isinstance(db_ev.get("candidate_targets"), list) else []
            util = (
                (float(total_conn) / float(max_conn))
                if (total_conn is not None and max_conn not in (None, 0))
                else None
            )
            if util is not None and util >= 0.80:
                db_conf = 0.94
                db_summary = (
                    f"PG16 连接使用率高 ({total_conn}/{max_conn}, {util:.0%})，"
                    f"存在 {idle_cnt if idle_cnt is not None else 0} 个 idle-in-transaction 会话"
                    f"（最长 {oldest_s if oldest_s is not None else 0}s）。"
                )
            elif total_conn is not None and max_conn is not None:
                has_idle_signal = (int(idle_cnt or 0) > 0) or (len(cand_targets) > 0)
                db_conf = 0.68 if has_idle_signal else 0.62
                db_summary = (
                    f"PG16 实测连接数 {total_conn}/{max_conn}（使用率 {util * 100:.1f}%，未达到连接池打满阈值），"
                    f"观测到 {idle_cnt if idle_cnt is not None else 0} 个 idle-in-transaction 会话"
                    f"（最长 {oldest_s if oldest_s is not None else 0}s，白名单候选目标 {len(cand_targets)} 个）；"
                    "连接池耗尽为待确认假设。"
                )
            else:
                db_conf = 0.30
                db_summary = "UNAVAILABLE: 未采集到 PG16 连接数遥测数据（数据缺失）。"

            err_5m = log_ev.get("error_count_5m")
            log_entries = log_ev.get("entries") if isinstance(log_ev.get("entries"), list) else []
            if err_5m is not None:
                log_conf = 0.86
                log_summary = (
                    f"应用日志 5 分钟内出现 {err_5m} 次连接错误，与 {service_name} 连接池告警相关。"
                )
            elif len(log_entries) > 0:
                log_conf = 0.82
                log_summary = (
                    f"Loki 实测检索到 {len(log_entries)} 条 {service_name} 相关错误日志，佐证数据库异常假设。"
                )
            else:
                log_conf = 0.0
                log_summary = f"UNAVAILABLE: 日志源未返回 {service_name} 错误计数或匹配日志（数据缺失）。"
            mapping = {
                "DB_AGENT": (db_conf, db_summary),
                "LOG_AGENT": (log_conf, log_summary),
                "CACHE_AGENT": (
                    0.35,
                    "Redis 7 命中率与延迟处于正常区间（模拟交叉校验），间接佐证瓶颈位于下游数据库连接池。",
                ),
            }
        elif fault_type == "slow_sql_lock_contention":
            mapping = {
                "DB_AGENT": (
                    0.93,
                    f"pg_locks 检测到 PID {db_ev.get('blocking_pids', [])} 持有 "
                    f"{db_ev.get('blocked_relation', 'pg_locks')} 锁（waiting_locks={db_ev.get('waiting_locks', 0)}）。",
                ),
                "LOG_AGENT": (
                    0.84,
                    f"慢查询日志显示 {log_ev.get('blocked_queries', 'N/A')} 条请求阻塞，P99 延迟 {log_ev.get('p99_latency_ms', 'N/A')}ms。",
                ),
                "CACHE_AGENT": (
                    0.28,
                    "缓存层未出现异常穿透或淘汰风暴（模拟交叉校验），佐证为数据库行/表锁争用。",
                ),
            }
        elif fault_type == "guidance_neo4j_slow_cypher":
            a2a_ev = evidence.get("a2a_diagnosis", {})
            mapping = {
                "DB_AGENT": (
                    0.92,
                    f"通过 A2A 导学适配器采集到 Neo4j 5分钟慢 Cypher 达 {a2a_ev.get('slow_cypher_count_5m', 27)} 次，"
                    f"连接池使用率 {a2a_ev.get('connection_pool_utilization', 0.94)}，存在缺失索引告警。",
                ),
                "LOG_AGENT": (
                    0.85,
                    f"导学服务错误日志显示 {log_ev.get('error_count_5m', 418)} 次图谱查询超时异常。",
                ),
                "CACHE_AGENT": (
                    0.30,
                    "Redis 缓存状态平稳，排除热点缓存击穿，佐证瓶颈位于 Neo4j 图谱慢查询。",
                ),
            }
        elif fault_type == "guidance_rag_retrieval_degradation":
            a2a_ev = evidence.get("a2a_diagnosis", {})
            mapping = {
                "CACHE_AGENT": (
                    0.91,
                    f"通过 A2A 导学适配器观测到 RAG 检索 P99 延迟 {a2a_ev.get('rag_p99_ms', 4910)}ms，"
                    f"空召回率升至 {a2a_ev.get('empty_recall_rate', 0.31)}。",
                ),
                "LOG_AGENT": (
                    0.84,
                    f"网关捕获 {log_ev.get('http_504_count_1m', 219)} 次 504 超时，集中于导学 RAG 检索链路。",
                ),
                "DB_AGENT": (
                    0.35,
                    "关系库与图库连接正常，符合向量检索参数过高引发的检索退化特征。",
                ),
            }
        else:
            mapping = {
                "CACHE_AGENT": (
                    0.95,
                    f"Redis 7 热点 Key `{db_ev.get('expired_hotkey', 'catalog:flash_sale:top100')}` 集中失效，"
                    f"miss_rate 达 {db_ev.get('miss_rate', 0.91)}，回源 QPS 放大 {db_ev.get('db_qps_amplification', '18.4x')}。",
                ),
                "LOG_AGENT": (
                    0.82,
                    f"网关 1 分钟内捕获 {log_ev.get('http_504_count_1m', 219)} 次 HTTP 504，集中于热点接口 {log_ev.get('hot_endpoint', '/api/catalog/flash-sale/items')}。",
                ),
                "DB_AGENT": (
                    0.42,
                    "数据库只读 QPS 短时飙升但无排他锁或连接泄漏，符合上游缓存击穿引发的被动回源特征。",
                ),
            }

        conf, summary = mapping.get(
            agent_id, (0.75, f"{agent_id} 基于 Runbook {skill.skill_id} 佐证根因为 {fault_type}。")
        )
        return DiagnosticHypothesis(
            agent_id=agent_id,
            root_cause_label=fault_type,
            confidence=conf,
            weight=1.0,
            evidence_summary=summary,
        )

    async def propose_remediation(
        self,
        *,
        fault_type: str,
        service_name: str,
        blackboard: dict[str, Any],
        alert_payload: dict[str, Any],
        skill: RunbookSkill,
    ) -> RemediationProposal:
        log_ev = blackboard.get("log_diagnostics", {}) or {}
        db_ev = blackboard.get("db_diagnostics", {}) or {}
        command = skill.remediation.command_template.format(service_name=service_name).strip()
        rollback = skill.remediation.rollback_command.format(service_name=service_name).strip()
        blast_radius = skill.remediation.blast_radius.strip()

        if fault_type == "db_connection_pool_exhausted":
            total_conn = db_ev.get("total_connections")
            max_conn = db_ev.get("max_connections")
            idle_cnt = db_ev.get("idle_in_transaction_count")
            oldest_s = db_ev.get("oldest_idle_tx_seconds")
            cand_targets = db_ev.get("candidate_targets") if isinstance(db_ev.get("candidate_targets"), list) else []
            target_pids = [t["pid"] for t in cand_targets if isinstance(t, dict) and isinstance(t.get("pid"), int)]
            db_name = db_ev.get("database_name") or "unknown"

            log_unavail = (
                not log_ev
                or log_ev.get("probe_available") is False
                or log_ev.get("log_source_available") is False
                or log_ev.get("error_count_5m") is None
            )
            log_clause = (
                "Loki 日志源 UNAVAILABLE（数据缺失，未采集到错误日志次数）"
                if log_unavail
                else f"日志采集到 5 分钟内 {log_ev.get('error_count_5m')} 次连接错误"
            )
            if total_conn is not None and max_conn not in (None, 0):
                util = float(total_conn) / float(max_conn)
                if util >= 0.80:
                    conn_clause = f"PG16 连接使用率偏高 ({total_conn}/{max_conn}, {util:.0%})"
                else:
                    conn_clause = f"PG16 实测连接数 {total_conn}/{max_conn}（使用率 {util * 100:.1f}%，未打满；待确认假设）"
            else:
                conn_clause = "PG16 连接数遥测 UNAVAILABLE（数据缺失）"

            root_cause = (
                f"{service_name}（库 {db_name}）：{conn_clause}，观测到 "
                f"{idle_cnt if idle_cnt is not None else 'UNAVAILABLE'} 个 idle-in-transaction 会话"
                f"（最长 {oldest_s if oldest_s is not None else 'UNAVAILABLE'}s，白名单目标 {len(target_pids)} 个）；"
                f"{log_clause}。"
            )
            if target_pids:
                blast_radius = (
                    f"Targets {len(target_pids)} approved idle-in-transaction session(s) "
                    f"on database {db_name} (PIDs: {target_pids}) and recycles {service_name} pool."
                )
                command = (
                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    f"WHERE datname = '{db_name}' AND pid = ANY(ARRAY{target_pids}) "
                    f"/* observed_oldest_idle_tx={oldest_s}s; recycle pool on {service_name} */"
                )
            elif db_ev.get("mode") == "live" or str(db_ev.get("evidence_source", "")).upper() == "LIVE":
                blast_radius = (
                    f"Targets 0 approved idle-in-transaction sessions on database {db_name} "
                    f"(observed idle_in_transaction_count={idle_cnt if idle_cnt is not None else 0})."
                )
                command = (
                    f"-- No approved target PIDs observed on database {db_name} "
                    f"(total_connections={total_conn}/{max_conn}); manual verification required."
                )
        elif fault_type == "slow_sql_lock_contention":
            log_unavail = (
                not log_ev
                or log_ev.get("probe_available") is False
                or log_ev.get("log_source_available") is False
            )
            log_clause = (
                "Loki 日志源 UNAVAILABLE（数据缺失）"
                if log_unavail
                else f"blocking {log_ev.get('blocked_queries', 'N/A')} queries (p99={log_ev.get('p99_latency_ms', 'N/A')}ms)"
            )
            root_cause = (
                f"PG16 lock contention observed: blocking_pids={db_ev.get('blocking_pids', [])}, "
                f"waiting_locks={db_ev.get('waiting_locks', 0)} on {db_ev.get('blocked_relation', 'pg_locks')}; "
                f"{log_clause}."
            )
        elif fault_type == "guidance_neo4j_slow_cypher":
            a2a_ev = blackboard.get("a2a_diagnosis", {})
            root_cause = (
                f"{service_name} Neo4j 知识图谱出现 {a2a_ev.get('slow_cypher_count_5m', 27)} 次慢 Cypher 查询"
                f"（连接池使用率 {a2a_ev.get('connection_pool_utilization', 0.94)}），需补建 Concept 索引并限流。"
            )
        elif fault_type == "guidance_rag_retrieval_degradation":
            a2a_ev = blackboard.get("a2a_diagnosis", {})
            root_cause = (
                f"{service_name} RAG 检索链路 P99 延迟达 {a2a_ev.get('rag_p99_ms', 4910)}ms，"
                f"空召回率 {a2a_ev.get('empty_recall_rate', 0.31)}，需下调 efSearch 并开启 BM25 降级。"
            )
        else:
            root_cause = (
                f"Hot key {db_ev.get('expired_hotkey', 'catalog:flash_sale:top100')} expired "
                f"simultaneously (miss_rate={db_ev.get('miss_rate', 0.91)}), amplifying DB QPS by "
                f"{db_ev.get('db_qps_amplification', '18.4x')} and triggering {log_ev.get('http_504_count_1m', 219)} 504s."
            )

        return RemediationProposal(
            root_cause_summary=root_cause,
            tool_name=skill.remediation.tool_name,
            proposed_command=command,
            blast_radius=blast_radius,
            rollback_command=rollback,
            rationale=(
                f"Correlated {skill.diagnostic_tools.log_agent} + {skill.diagnostic_tools.db_agent} "
                f"evidence under {skill.skill_id}. High-risk write action requires human approval."
            ),
        )

    async def parse_nl_incident(
        self,
        *,
        query: str,
        skills: list[RunbookSkill],
        available_peers: list[dict[str, Any]],
    ) -> NLIncidentDraft:
        q = query.lower()
        if any(k in q for k in ("neo4j", "cypher", "图谱", "知识图谱")):
            fault_type = "guidance_neo4j_slow_cypher"
            suggested_skill: str | None = "diagnose_neo4j_cypher"
            summary = "识别为学院智能导学 Neo4j 知识图谱慢 Cypher / 连接池耗尽故障，将通过 A2A 委派只读图谱诊断。"
        elif any(k in q for k in ("rag", "召回", "向量", "检索", "milvus")):
            fault_type = "guidance_rag_retrieval_degradation"
            suggested_skill = "diagnose_rag_pipeline"
            summary = "识别为学院智能导学 RAG 检索延迟飙升 / 空召回率异常，将通过 A2A 委派只读检索链路诊断。"
        elif any(k in q for k in ("redis", "缓存", "击穿", "stampede", "热点")):
            fault_type = "redis_cache_stampede"
            suggested_skill = None
            summary = "识别为 Redis 热点 Key 失效引发的缓存击穿故障，将启动只读日志与缓存探针排查。"
        elif any(k in q for k in ("锁", "lock", "慢sql", "slow sql")):
            fault_type = "slow_sql_lock_contention"
            suggested_skill = None
            summary = "识别为 PostgreSQL 16 慢 SQL 锁争用故障，将启动锁树与慢查询诊断。"
        else:
            fault_type = "db_connection_pool_exhausted"
            suggested_skill = None
            summary = "识别为 PostgreSQL 16 连接池耗尽故障，将启动只读连接状态与错误日志排查。"

        matched = next((s for s in skills if s.fault_type == fault_type), skills[0])
        target_peer: str | None = None
        if suggested_skill:
            for peer in available_peers:
                card = peer.get("card") or {}
                skill_ids = {sk.get("id") for sk in (card.get("skills") or [])}
                if suggested_skill in skill_ids:
                    target_peer = str(peer.get("base_url"))
                    break

        severity = "P0" if any(k in q for k in ("p0", "紧急", "崩溃", "瘫痪", "不可用")) else matched.default_severity
        return NLIncidentDraft(
            fault_type=matched.fault_type,
            service_name=matched.default_service,
            matched_runbook=matched.skill_id,
            target_a2a_peer=target_peer,
            suggested_skill=suggested_skill,
            severity=severity,
            parsed_summary=summary,
        )


def build_llm_provider(settings: Settings) -> LLMProvider:
    provider = settings.llm_provider.strip().lower()
    if provider == "mock":
        return MockLLMProvider()
    if provider in {"deepseek", "openai", "openai_compatible"}:
        if not settings.llm_api_key.strip():
            raise ValueError(
                f"LLM_API_KEY must be configured when LLM_PROVIDER={settings.llm_provider!r}."
            )
        return OpenAICompatibleLLMProvider(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model=settings.llm_model,
            timeout_seconds=settings.llm_timeout_seconds,
        )
    raise ValueError(f"Unsupported LLM_PROVIDER={settings.llm_provider!r}")
