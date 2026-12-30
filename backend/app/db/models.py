from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Identity,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base


class Incident(Base):
    __tablename__ = "incidents"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    idempotency_key: Mapped[str | None] = mapped_column(String(128), unique=True, nullable=True)
    alert_fingerprint: Mapped[str | None] = mapped_column(String(128), nullable=True)
    dedup_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    last_triggered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    severity: Mapped[str] = mapped_column(String(32), nullable=False)
    service_name: Mapped[str] = mapped_column(String(128), nullable=False)
    team_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="default-sre-team",
        server_default=text("'default-sre-team'"),
        index=True,
    )
    fault_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True, default="OPEN")
    alert_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    blackboard: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    root_cause_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    tasks: Mapped[list["AgentTask"]] = relationship(
        back_populates="incident", cascade="all, delete-orphan", order_by="AgentTask.step_order"
    )
    approval: Mapped["RemediationApproval | None"] = relationship(
        back_populates="incident", cascade="all, delete-orphan", uselist=False
    )
    traces: Mapped[list["TraceEvent"]] = relationship(
        back_populates="incident", cascade="all, delete-orphan", order_by="TraceEvent.id"
    )
    trajectory: Mapped["IncidentTrajectory | None"] = relationship(
        back_populates="incident", cascade="all, delete-orphan", uselist=False
    )

    __table_args__ = (
        Index("ix_incidents_alert_payload_gin", "alert_payload", postgresql_using="gin"),
        Index("ix_incidents_blackboard_gin", "blackboard", postgresql_using="gin"),
        Index("ix_incidents_created_id", "created_at", "id"),
        Index(
            "uq_incidents_active_fingerprint",
            "alert_fingerprint",
            unique=True,
            postgresql_where=text(
                "alert_fingerprint IS NOT NULL AND status NOT IN ('RESOLVED', 'FAILED', 'REJECTED')"
            ),
        ),
    )


class AgentTask(Base):
    __tablename__ = "agent_tasks"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="CASCADE"), nullable=False, index=True
    )
    agent_role: Mapped[str] = mapped_column(String(64), nullable=False)
    step_order: Mapped[int] = mapped_column(Integer, nullable=False)
    action_type: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="QUEUED")
    input_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    output_payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    max_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=3, server_default=text("3")
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    dead_letter_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    dead_lettered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    incident: Mapped[Incident] = relationship(back_populates="tasks")

    __table_args__ = (
        Index("ix_agent_tasks_queue_order", "status", "step_order", "created_at"),
        Index(
            "ix_agent_tasks_queued_partial",
            "step_order",
            "created_at",
            postgresql_where=text("status = 'QUEUED'"),
        ),
        Index(
            "ix_agent_tasks_running_lease",
            "lease_expires_at",
            postgresql_where=text("status = 'RUNNING'"),
        ),
    )


class OutboxEvent(Base):
    """Transactional Outbox: written in the same PG16 transaction as its TraceEvent."""

    __tablename__ = "outbox_events"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    incident_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="CASCADE"), nullable=False, index=True
    )
    trace_event_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("trace_events.id", ondelete="CASCADE"), nullable=False, unique=True
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="PENDING")
    retry_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    dead_letter_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    dead_lettered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        Index(
            "ix_outbox_events_pending",
            "id",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "ix_outbox_events_dlq",
            "dead_lettered_at",
            postgresql_where=text("status = 'DEAD_LETTER'"),
        ),
    )


class RemediationApproval(Base):
    __tablename__ = "remediation_approvals"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="CASCADE"), unique=True, nullable=False
    )
    task_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("agent_tasks.id", ondelete="CASCADE"), nullable=False
    )
    skill_id: Mapped[str] = mapped_column(String(128), nullable=False)
    risk_level: Mapped[str] = mapped_column(String(32), nullable=False)
    proposed_command: Mapped[str] = mapped_column(Text, nullable=False)
    action_plan: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True, default="PENDING")
    execution_plan_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    approved_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    approved_by_role: Mapped[str | None] = mapped_column(String(32), nullable=True)
    approval_comment: Mapped[str | None] = mapped_column(Text, nullable=True)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    executed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    execution_result: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    incident: Mapped[Incident] = relationship(back_populates="approval")


class TraceEvent(Base):
    __tablename__ = "trace_events"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    incident_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="CASCADE"), nullable=False, index=True
    )
    agent_role: Mapped[str] = mapped_column(String(64), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    risk_tier: Mapped[str] = mapped_column(String(32), nullable=False, default="NONE")
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    incident: Mapped[Incident] = relationship(back_populates="traces")

    __table_args__ = (
        Index("ix_trace_events_payload_gin", "payload", postgresql_using="gin"),
        Index("ix_trace_events_created_id", "created_at", "id"),
        Index("ix_trace_events_incident_id_id", "incident_id", "id"),
    )


class IncidentTrajectory(Base):
    __tablename__ = "incident_trajectories"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    incident_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="CASCADE"), unique=True, nullable=False
    )
    skill_id: Mapped[str] = mapped_column(String(128), nullable=False)
    fault_type: Mapped[str] = mapped_column(String(64), nullable=False)
    root_cause: Mapped[str] = mapped_column(Text, nullable=False)
    resolution_command: Mapped[str] = mapped_column(Text, nullable=False)
    trajectory_doc: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    incident: Mapped[Incident] = relationship(back_populates="trajectory")

    __table_args__ = (
        Index("ix_incident_trajectories_doc_gin", "trajectory_doc", postgresql_using="gin"),
    )


class A2APeer(Base):
    """Persisted external A2A peer agent registered via the control plane."""

    __tablename__ = "a2a_peers"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    base_url: Mapped[str] = mapped_column(String(512), unique=True, nullable=False)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    version: Mapped[str] = mapped_column(String(32), nullable=False, default="1.0.0")
    agent_card: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class EvalRun(Base):
    """Batch evaluation run metadata and aggregated QCP + failure-attribution summary."""

    __tablename__ = "eval_runs"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    team_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    model_tag: Mapped[str] = mapped_column(String(128), nullable=False, default="mock")
    provider: Mapped[str] = mapped_column(String(64), nullable=False, default="UNKNOWN")
    model_config_version: Mapped[str] = mapped_column(String(64), nullable=False, default="UNKNOWN")
    prompt_version: Mapped[str] = mapped_column(String(64), nullable=False, default="v1.0")
    scorer_version: Mapped[str] = mapped_column(String(64), nullable=False, default="UNKNOWN")
    taxonomy_version: Mapped[str] = mapped_column(String(64), nullable=False, default="UNKNOWN")
    gate_config_version: Mapped[str] = mapped_column(String(64), nullable=False, default="UNKNOWN")
    execution_mode: Mapped[str] = mapped_column(String(32), nullable=False, default="UNKNOWN")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING", index=True)
    incident_ids: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    ground_truths: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False, default=dict)
    case_specs: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    execution_track: Mapped[str] = mapped_column(String(64), nullable=False, default="UNKNOWN")
    dataset_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    dataset_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    sampling_config: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    run_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    gate_status: Mapped[str] = mapped_column(String(32), nullable=False, default="UNKNOWN")
    harness_summary: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    summary_metrics: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    case_results: Mapped[list["EvalCaseResult"]] = relationship(
        back_populates="eval_run", cascade="all, delete-orphan", order_by="EvalCaseResult.created_at"
    )

    __table_args__ = (
        Index("ix_eval_runs_created_id", "created_at", "id"),
        Index("ix_eval_runs_team_created_id", "team_id", "created_at", "id"),
        Index(
            "uq_eval_runs_team_run_key",
            "team_id",
            "run_key",
            unique=True,
            postgresql_where=text("run_key IS NOT NULL"),
        ),
        Index(
            "ix_eval_runs_pending_partial",
            "created_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
    )


class EvalCaseResult(Base):
    """Per-incident hybrid evaluation score, QCP metrics, and failure attribution."""

    __tablename__ = "eval_case_results"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("eval_runs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    incident_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="CASCADE"), nullable=False, index=True
    )
    team_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    case_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    raw_prediction: Mapped[str | None] = mapped_column(Text, nullable=True)
    canonical_prediction: Mapped[str | None] = mapped_column(String(128), nullable=True)
    effective_evidence_snapshot: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    trace_summary: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    rule_score: Mapped[float] = mapped_column(Float, nullable=False)
    judge_score: Mapped[float | None] = mapped_column(Float, nullable=True)
    overall_score: Mapped[float] = mapped_column(Float, nullable=False)
    evaluation_status: Mapped[str] = mapped_column(String(32), nullable=False, default="UNKNOWN")
    judge_status: Mapped[str] = mapped_column(String(32), nullable=False, default="UNKNOWN")
    gate_status: Mapped[str] = mapped_column(String(32), nullable=False, default="UNKNOWN")
    case_spec: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    l1_assertions: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    l2_groundedness: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    l3_trajectory: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    usage_telemetry: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    l4_gate: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    qcp_metrics: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    failure_category: Mapped[str] = mapped_column(String(64), nullable=False, default="PASS")
    rule_breakdown: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    judge_rationale: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    eval_run: Mapped[EvalRun] = relationship(back_populates="case_results")

    __table_args__ = (
        Index("ix_eval_case_results_run_created_id", "run_id", "created_at", "id"),
        UniqueConstraint("run_id", "incident_id", name="uq_eval_case_results_run_incident"),
    )


class SafetyWriteControl(Base):
    """Authoritative multi-replica Fail-Closed emergency write-stop state in PostgreSQL 16."""

    __tablename__ = "safety_write_controls"

    control_key: Mapped[str] = mapped_column(Text, primary_key=True)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    reason: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default=text("''"))
    updated_by: Mapped[str] = mapped_column(
        Text, nullable=False, default="system", server_default=text("'system'")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class CopilotConversation(Base):
    """Persistent multi-turn conversation for the Interactive AIOps Copilot (Stage 1)."""

    __tablename__ = "copilot_conversations"

    id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True, default=uuid4)
    owner_actor_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    owner_role: Mapped[str] = mapped_column(String(32), nullable=False)
    team_id: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="default-sre-team",
        server_default=text("'default-sre-team'"),
        index=True,
    )
    title: Mapped[str] = mapped_column(
        String(255), nullable=False, default="新排障会话", server_default=text("'新排障会话'")
    )
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, index=True, default="ACTIVE", server_default=text("'ACTIVE'")
    )
    active_incident_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="SET NULL"), nullable=True, index=True
    )
    pending_context: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    creation_idempotency_key: Mapped[str | None] = mapped_column(
        String(128), nullable=True
    )
    creation_request_hash: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    turn_epoch: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )

    messages: Mapped[list["CopilotMessage"]] = relationship(
        back_populates="conversation",
        cascade="all, delete-orphan",
        order_by="CopilotMessage.id",
    )

    __table_args__ = (
        Index("ix_copilot_conversations_owner_updated", "owner_actor_id", "updated_at", "id"),
        Index(
            "uq_copilot_conversations_owner_team_create_key",
            "owner_actor_id",
            "team_id",
            "creation_idempotency_key",
            unique=True,
            postgresql_where=text("creation_idempotency_key IS NOT NULL"),
        ),
    )


class CopilotMessage(Base):
    """Single persisted message inside a CopilotConversation."""

    __tablename__ = "copilot_messages"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    conversation_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("copilot_conversations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    message_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default="text", server_default=text("'text'")
    )
    content: Mapped[str] = mapped_column(Text, nullable=False)
    incident_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="SET NULL"), nullable=True, index=True
    )
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    conversation: Mapped[CopilotConversation] = relationship(back_populates="messages")

    __table_args__ = (
        Index("ix_copilot_messages_conv_id_id", "conversation_id", "id"),
    )


class CopilotMessageOperation(Base):
    """Durable PostgreSQL idempotency record for Copilot message submissions (Phase 9.0 Stage 1.0.1)."""

    __tablename__ = "copilot_message_operations"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    conversation_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("copilot_conversations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    owner_actor_id: Mapped[str] = mapped_column(String(128), nullable=False)
    operation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="IN_PROGRESS", server_default=text("'IN_PROGRESS'")
    )
    fencing_token: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=1, server_default=text("1")
    )
    base_turn_epoch: Mapped[int | None] = mapped_column(Integer, nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    user_message_id: Mapped[int | None] = mapped_column(
        BigInteger, ForeignKey("copilot_messages.id", ondelete="SET NULL"), nullable=True
    )
    assistant_message_id: Mapped[int | None] = mapped_column(
        BigInteger, ForeignKey("copilot_messages.id", ondelete="SET NULL"), nullable=True
    )
    incident_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), ForeignKey("incidents.id", ondelete="SET NULL"), nullable=True, index=True
    )
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )

    __table_args__ = (
        UniqueConstraint(
            "conversation_id",
            "owner_actor_id",
            "operation_id",
            name="uq_copilot_msg_ops_conv_actor_op",
        ),
        Index("ix_copilot_msg_ops_status_updated", "status", "updated_at"),
        Index(
            "ix_copilot_msg_ops_in_progress_lease",
            "lease_expires_at",
            postgresql_where=text("status = 'IN_PROGRESS'"),
        ),
    )
