from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, ValidationInfo, model_validator


class HealthResponse(BaseModel):
    status: str
    postgres: str
    redis: str


class ActorOut(BaseModel):
    actor_id: str
    role: str


class SkillOut(BaseModel):
    skill_id: str
    fault_type: str
    title: str
    description: str
    default_severity: str
    default_service: str
    diagnostic_tools: dict[str, str]
    remediation_tool: str
    risk_level: str


class InjectIncidentRequest(BaseModel):
    fault_type: str = Field(default="db_connection_pool_exhausted", min_length=1, max_length=64)
    title: str | None = Field(default=None, max_length=255)
    severity: str | None = Field(default=None, pattern="^(P0|P1|P2|P3)$")
    service_name: str | None = Field(default=None, max_length=128)
    alert_payload: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, max_length=128)


class ApprovalDecisionRequest(BaseModel):
    operator: str = Field(default="sre-oncall", min_length=1, max_length=128)
    comment: str | None = Field(default=None, max_length=500)


class AgentTaskOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    incident_id: UUID
    agent_role: str
    step_order: int
    action_type: str
    status: str
    input_payload: dict[str, Any]
    output_payload: dict[str, Any]
    worker_id: str | None
    lease_owner: str | None
    lease_expires_at: datetime | None
    attempt_count: int
    max_attempts: int
    error_message: str | None
    created_at: datetime
    completed_at: datetime | None


class ApprovalOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    incident_id: UUID
    task_id: UUID
    skill_id: str
    risk_level: str
    proposed_command: str
    action_plan: dict[str, Any]
    status: str
    execution_plan_hash: str | None = None
    expires_at: datetime | None = None
    approved_by: str | None
    approved_by_role: str | None
    approval_comment: str | None
    decided_at: datetime | None
    executed_at: datetime | None
    execution_result: dict[str, Any] | None
    created_at: datetime


class TraceEventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    _routing_context_applied: bool = PrivateAttr(default=False)

    id: int
    incident_id: UUID
    agent_role: str
    event_type: str
    risk_tier: str
    summary: str
    payload: dict[str, Any]
    created_at: datetime

    @model_validator(mode="wrap")
    @classmethod
    def _project_copilot_trace(cls, data: Any, handler: Any, info: ValidationInfo) -> "TraceEventOut":
        ctx = info.context or {}
        if (
            isinstance(data, cls)
            and data._routing_context_applied
            and "trusted_routing" not in ctx
        ):
            return data
        obj: TraceEventOut = handler(data)
        from app.copilot.redaction import project_copilot_trace_fields

        is_copilot = bool(ctx.get("is_copilot_incident")) or (
            isinstance(obj.payload, dict) and obj.payload.get("source") == "copilot_readonly"
        )
        if is_copilot:
            safe_summary, safe_payload = project_copilot_trace_fields(
                event_type=obj.event_type,
                summary=obj.summary,
                payload=obj.payload,
                is_copilot=True,
                allowlist=ctx.get("trusted_routing"),
            )
            obj.summary = safe_summary
            obj.payload = safe_payload
        if "trusted_routing" in ctx:
            obj._routing_context_applied = True
        return obj


class TrajectoryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    incident_id: UUID
    skill_id: str
    fault_type: str
    root_cause: str
    resolution_command: str
    trajectory_doc: dict[str, Any]
    created_at: datetime


class IncidentSummaryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    _routing_context_applied: bool = PrivateAttr(default=False)
    _is_copilot_incident: bool = PrivateAttr(default=False)

    id: UUID
    idempotency_key: str | None
    alert_fingerprint: str | None = None
    dedup_count: int = 1
    last_triggered_at: datetime | None = None
    title: str
    severity: str
    service_name: str
    fault_type: str
    status: str
    alert_payload: dict[str, Any]
    blackboard: dict[str, Any]
    root_cause_summary: str | None
    version: int
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None

    @model_validator(mode="wrap")
    @classmethod
    def _project_copilot_shared_fields(
        cls, data: Any, handler: Any, info: ValidationInfo
    ) -> "IncidentSummaryOut":
        ctx = info.context or {}
        if (
            isinstance(data, cls)
            and data._routing_context_applied
            and "trusted_routing" not in ctx
        ):
            return data
        obj: IncidentSummaryOut = handler(data)
        from app.copilot.redaction import (
            is_copilot_incident_fields,
            project_copilot_blackboard,
            project_copilot_shared_payload,
            redact_copilot_text,
        )

        is_cop = bool(ctx.get("is_copilot_incident")) or obj._is_copilot_incident or is_copilot_incident_fields(
            obj.idempotency_key, obj.alert_payload, obj.blackboard
        )
        if is_cop:
            allowlist = ctx.get("trusted_routing")
            obj._is_copilot_incident = True
            obj.idempotency_key = None
            obj.alert_payload = project_copilot_shared_payload(
                obj.alert_payload, allowlist=allowlist
            )
            obj.blackboard = project_copilot_blackboard(obj.blackboard, allowlist=allowlist)
            obj.title = redact_copilot_text(obj.title) or obj.title
        if "trusted_routing" in ctx:
            obj._routing_context_applied = True
        return obj


class AlertmanagerAlertIn(BaseModel):
    status: str = "firing"
    fingerprint: str | None = Field(default=None, max_length=128)
    labels: dict[str, str] = Field(default_factory=dict)
    annotations: dict[str, str] = Field(default_factory=dict)
    startsAt: str | None = None
    endsAt: str | None = None
    generatorURL: str | None = None


class AlertmanagerWebhookPayload(BaseModel):
    version: str = "4"
    status: str = "firing"
    receiver: str | None = None
    groupLabels: dict[str, str] = Field(default_factory=dict)
    commonLabels: dict[str, str] = Field(default_factory=dict)
    commonAnnotations: dict[str, str] = Field(default_factory=dict)
    alerts: list[AlertmanagerAlertIn] = Field(default_factory=list)


class AlertmanagerItemResult(BaseModel):
    fingerprint: str
    incident_id: UUID | None = None
    action: str
    dedup_count: int = 0
    incident_status: str | None = None


class AlertmanagerWebhookResponse(BaseModel):
    status: str = "ok"
    processed: int
    results: list[AlertmanagerItemResult]


class A2APeerDiscoverRequest(BaseModel):
    base_url: str = Field(min_length=8, max_length=512)


class A2APeerDiscoverResponse(BaseModel):
    base_url: str
    card: dict[str, Any]


class A2APeerRegisterRequest(BaseModel):
    base_url: str = Field(min_length=8, max_length=512)
    enabled: bool = True


class A2APeerToggleRequest(BaseModel):
    enabled: bool


class A2APeerOut(BaseModel):
    id: UUID | None = None
    base_url: str
    status: str
    enabled: bool = True
    source: str = "db"
    card: dict[str, Any] | None = None
    error: str | None = None
    created_by: str | None = None
    created_at: datetime | None = None


class NLParseRequest(BaseModel):
    query: str = Field(min_length=2, max_length=2000)


class NLParseResponse(BaseModel):
    query: str
    fault_type: str
    service_name: str
    matched_runbook: str
    target_a2a_peer: str | None = None
    suggested_skill: str | None = None
    severity: str = Field(default="P1", pattern="^(P0|P1|P2|P3)$")
    parsed_summary: str


class NLConfirmRequest(BaseModel):
    query: str = Field(min_length=2, max_length=2000)
    fault_type: str = Field(min_length=1, max_length=64)
    service_name: str = Field(min_length=1, max_length=128)
    matched_runbook: str = Field(min_length=1, max_length=128)
    target_a2a_peer: str | None = Field(default=None, max_length=512)
    suggested_skill: str | None = Field(default=None, max_length=128)
    severity: str = Field(default="P1", pattern="^(P0|P1|P2|P3)$")
    parsed_summary: str = Field(min_length=1, max_length=1000)


class IncidentDetailOut(IncidentSummaryOut):
    tasks: list[AgentTaskOut]
    approval: ApprovalOut | None
    trajectory: TrajectoryOut | None

    @model_validator(mode="after")
    def _sanitize_copilot_tasks(self, info: ValidationInfo) -> "IncidentDetailOut":
        from app.copilot.redaction import (
            _strip_forbidden_recursive,
            is_copilot_incident_fields,
            redact_copilot_text,
        )

        ctx = info.context or {}
        is_cop = (
            self._is_copilot_incident
            or bool(ctx.get("is_copilot_incident"))
            or is_copilot_incident_fields(self.idempotency_key, self.alert_payload, self.blackboard)
        )
        if is_cop:
            self._is_copilot_incident = True
            for t in self.tasks:
                t.error_message = redact_copilot_text(t.error_message)
                t.input_payload = _strip_forbidden_recursive(t.input_payload)
        return self


class ObservabilitySpanOut(BaseModel):
    span_id: str
    parent_span_id: str | None = None
    trace_id: str
    service_name: str
    name: str
    stage_name: str | None = None
    is_business_stage: bool = False
    start_time_ns: int
    duration_ms: float
    offset_ms: float = 0.0
    status: str = "OK"
    attributes: dict[str, Any] = Field(default_factory=dict)


class ObservabilityLogEntryOut(BaseModel):
    timestamp_ns: str
    timestamp_iso: str
    service_name: str
    level: str = "INFO"
    message: str
    trace_id: str | None = None
    span_id: str | None = None
    raw_line: str
    fields: dict[str, Any] = Field(default_factory=dict)


class IncidentObservabilityOut(BaseModel):
    incident_id: UUID
    trace_id: str | None = None
    grafana_trace_url: str | None = None
    tempo_available: bool = False
    tempo_error: str | None = None
    loki_available: bool = False
    loki_error: str | None = None
    include_low_level: bool = False
    total_spans: int = 0
    business_span_count: int = 0
    hidden_low_level_spans: int = 0
    total_duration_ms: float = 0.0
    services: list[str] = Field(default_factory=list)
    spans: list[ObservabilitySpanOut] = Field(default_factory=list)
    logs: list[ObservabilityLogEntryOut] = Field(default_factory=list)


class GuidanceDependencyStatus(BaseModel):
    configured: bool = False
    probed: bool = False
    available: bool | None = None
    rtt_ms: float | None = None
    error: str | None = None


class GuidanceConnectionOut(BaseModel):
    peer_found: bool
    peer_name: str | None = None
    adapter_mode: str | None = None
    neo4j: GuidanceDependencyStatus = Field(default_factory=GuidanceDependencyStatus)
    advisor: GuidanceDependencyStatus = Field(default_factory=GuidanceDependencyStatus)
    rag_health_configured: bool = False
    rag_metrics_configured: bool = False
    neo4j_password_configured: bool = False
    note: str | None = None
    error: str | None = None


class DLQItemOut(BaseModel):
    item_type: str
    item_id: str
    incident_id: UUID
    status: str
    event_or_role: str
    action_type: str | None = None
    retry_count: int
    last_error: str | None = None
    dead_letter_reason: str | None = None
    dead_lettered_at: datetime | None = None
    created_at: datetime


class DLQListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    quarantined_orphan_count: int = 0
    items: list[DLQItemOut] = Field(default_factory=list)


class DLQReplayResponse(BaseModel):
    status: str = "replayed"
    item_type: str
    item_id: str
    incident_id: UUID
    replayed_by: str
    new_status: str


# ---------------------------------------------------------------------------
# Phase 9.0 Stage 1: Interactive AIOps Copilot Schemas
# ---------------------------------------------------------------------------


class CopilotCapabilitiesOut(BaseModel):
    mode: str
    authorized_services: list[str] = Field(default_factory=list)
    read_only_tools: list[str] = Field(default_factory=list)
    runbooks: list[dict[str, Any]] = Field(default_factory=list)
    safety_policy: dict[str, Any] = Field(default_factory=dict)


class CopilotConversationCreateRequest(BaseModel):
    title: str | None = Field(default=None, max_length=120)
    idempotency_key: str | None = Field(default=None, min_length=8, max_length=128)


class CopilotMessageCreateRequest(BaseModel):
    content: str = Field(min_length=1, max_length=2000)
    operation_id: str | None = Field(default=None, min_length=8, max_length=128)


class CopilotMessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    conversation_id: UUID
    role: str
    message_type: str
    content: str
    incident_id: UUID | None = None
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


class CopilotConversationSummaryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    owner_actor_id: str
    owner_role: str
    title: str
    status: str
    active_incident_id: UUID | None = None
    created_at: datetime
    updated_at: datetime


class CopilotConversationDetailOut(CopilotConversationSummaryOut):
    pending_context: dict[str, Any] = Field(default_factory=dict)
    messages: list[CopilotMessageOut] = Field(default_factory=list)
    incident: IncidentDetailOut | None = None
    conversation_version: int = 1
    latest_message_id: int = 0
    latest_trace_id: int = 0


class CopilotTurnResponse(BaseModel):
    conversation: CopilotConversationSummaryOut
    user_message: CopilotMessageOut
    assistant_message: CopilotMessageOut
    incident: IncidentSummaryOut | None = None
    operation_id: str | None = None
    operation_status: str = "COMPLETED"
    idempotent_replay: bool = False


class CopilotOperationReconcileRequest(BaseModel):
    operation_id: str = Field(min_length=1, max_length=128)


class CopilotOperationReconcileResponse(BaseModel):
    operation_id: str
    operation_status: str
    reconciled_action: str
    safe_to_retry: bool = False
    conversation: CopilotConversationSummaryOut
    user_message: CopilotMessageOut | None = None
    assistant_message: CopilotMessageOut | None = None
    incident: IncidentSummaryOut | None = None
